// Project:   dfe-transform-vrl
// File:      src/engine/bounded/guards.rs
// Purpose:   Bounds on grok filters and InfluxDB line protocol
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `parse_groks` filters call vrl's parsers directly and read an object's keys
//! as paths, so a call is checked on the text each filter receives.
//! `parse_influxdb` gives every field its line's measurement and tags.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::{Debug, Display};
use std::sync::{Arc, OnceLock};

use influxdb_line_protocol::split_lines;
use vrl::compiler::function::{ArgumentList, Compiled, Example, FunctionCompileContext, Parameter};
use vrl::compiler::state::{RuntimeState, TypeState};
use vrl::compiler::value::VrlValueConvert;
use vrl::compiler::{Context, Expression, ExpressionError, Function, Resolved, TargetValue};
use vrl::datadog_grok::parse_grok::parse_grok;
use vrl::datadog_grok::parse_grok_rules::{GrokRule, parse_grok_rules};
use vrl::parsing::query_string::parse_query_string;
use vrl::parsing::ruby_hash::parse_ruby_hash;
use vrl::parsing::xml::ParseXmlConfig;
use vrl::path::{OwnedSegment, parse_value_path};
use vrl::value::{KeyString, ObjectMap, Secrets, Value};

use super::{
    Call, MAX_BYTES, MAX_DEPTH, MAX_NAMESPACES, MAX_OBJECTS, MAX_PADDING, bracket_depth,
    element_starts, hash_fits, read_xml, too_deep, too_large, too_many_objects, too_padded, values,
};

/// What one metric holds beside its line's text.
const METRIC_BYTES: usize = 8 * size_of::<Value>();

/// `parse_groks`'s patterns and aliases, which the program fixes when it compiles.
pub(super) struct Patterns {
    patterns: Vec<String>,
    aliases: BTreeMap<KeyString, String>,
}

impl Patterns {
    /// `None` where an argument isn't constant text, which vrl's compile rejects.
    pub(super) fn read(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        let text = |expr: &dyn Expression| {
            let value = expr.resolve_constant(state)?;
            value.try_bytes_utf8_lossy().ok().map(Cow::into_owned)
        };
        let patterns = arguments
            .optional_array("patterns")
            .ok()??
            .iter()
            .map(|expr| text(expr))
            .collect::<Option<_>>()?;
        let aliases = arguments
            .optional_object("aliases")
            .ok()?
            .unwrap_or_default()
            .iter()
            .map(|(name, expr)| Some((name.clone(), text(expr)?)))
            .collect::<Option<_>>()?;
        Some(Self { patterns, aliases })
    }

    /// The rules vrl compiles from them.
    pub(super) fn rules(&self) -> Option<Vec<GrokRule>> {
        parse_grok_rules(&self.patterns, &self.aliases).ok()
    }
}

/// What one grok filter does with the text it receives.
enum Step {
    Json,
    Query,
    RubyHash,
    Xml,
    KeyValue,
    /// Splits the text, and hands each part to a parser that recurses.
    SplitRecursing {
        hashes: bool,
    },
    /// Splits the text, and hands each part to `keyvalue`.
    SplitPairs,
    /// Splits the text, and hands each part to `json`.
    SplitJson,
    /// Splits the text, and hands each part to `querystring`. `None` where the
    /// delimiter can't be read.
    SplitQueries(Option<Box<str>>),
    /// Neither recurses on the text nor reads it as keys.
    Other,
}

/// What a program's filters need.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Checks {
    /// Only the length of the line.
    Nothing,
    /// The text each filter receives.
    Each,
    /// The same, on a line short enough for `rubyhash`.
    Hashes,
    /// The same, on a line short enough for `keyvalue`.
    Pairs,
}

impl Step {
    fn of<F: Display + Debug>(filter: &F) -> Self {
        let name = filter.to_string();
        match name.as_str() {
            "Json" => Self::Json,
            "QueryString" => Self::Query,
            "RubyHash" => Self::RubyHash,
            "Xml" => Self::Xml,
            "KeyValue(..)" => Self::KeyValue,
            // A split's inner filter shows only in its debug form.
            "Array(..)" => {
                let inner = format!("{filter:?}");
                let hashes = inner.contains("Rubyhash");
                if hashes || inner.contains("Xml") {
                    Self::SplitRecursing { hashes }
                } else if inner.contains("KeyValue") {
                    Self::SplitPairs
                } else if inner.contains("Json") {
                    Self::SplitJson
                } else if inner.contains("Querystring") {
                    Self::SplitQueries(delimiter(&inner).map(Into::into))
                } else {
                    Self::Other
                }
            }
            _ => Self::Other,
        }
    }

    const fn checks(&self) -> Checks {
        match self {
            Self::Other => Checks::Nothing,
            Self::KeyValue | Self::SplitPairs => Checks::Pairs,
            Self::RubyHash | Self::SplitRecursing { hashes: true } => Checks::Hashes,
            _ => Checks::Each,
        }
    }
}

/// What the filters in `rules` need checked.
pub(super) fn checks(rules: &[GrokRule]) -> Checks {
    rules
        .iter()
        .flat_map(|rule| rule.fields.values())
        .flat_map(|field| &field.filters)
        .map(|filter| Step::of(filter).checks())
        .max()
        .unwrap_or(Checks::Nothing)
}

pub(super) fn groks(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let Some((rules, needed)) = &call.rules else {
        return Err("parse_groks: the patterns can't be checked".into());
    };
    let most = match needed {
        Checks::Pairs => values::MAX_PAIR_TEXT,
        Checks::Hashes => values::MAX_TREE_TEXT,
        _ => call.limit,
    };
    values::within(&value, most, call.name)?;
    if let Some(parsed) = call.groks.as_ref().and_then(|groks| groks.parse(&value)) {
        return parsed;
    }
    let text = value.try_bytes_utf8_lossy()?;
    let rules = match needed {
        Checks::Nothing => rules,
        _ => captures_fit(rules, &text)?,
    };
    parse_grok(&text, rules)
        .map(|object| object.parsed)
        .map_err(|e| format!("unable to parse grok: {e}").into())
}

/// Check what the first rule matching `text` captures, and give the rules from
/// that one on for `parse_grok` to run.
fn captures_fit<'a>(rules: &'a [GrokRule], text: &str) -> Result<&'a [GrokRule], ExpressionError> {
    for (i, rule) in rules.iter().enumerate() {
        // `parse_grok` reports a match that fails.
        let Ok(found) = rule.pattern.match_against(text) else {
            return Ok(&rules[i..]);
        };
        let Some(captures) = found else {
            continue;
        };
        let (mut padding, mut levels) = (0, 0);
        // A field has at most a number filter ahead of its named one, so each
        // filter is given the captured text.
        for (name, captured) in captures.iter() {
            if !captured.is_empty()
                && let Some(field) = rule.fields.get(name)
            {
                for filter in &field.filters {
                    filter_fits(&Step::of(filter), captured, &mut padding, &mut levels)?;
                }
            }
        }
        return Ok(&rules[i..]);
    }
    Ok(&[])
}

/// Fail `captured` where the filter given it would nest or pad past a bound.
/// Text its parser can't read fails the filter too.
fn filter_fits(
    step: &Step,
    captured: &str,
    padding: &mut usize,
    levels: &mut usize,
) -> Result<(), ExpressionError> {
    let parsed = match step {
        Step::Json => {
            values::fits(values::json_units(captured.as_bytes()), "parse_groks")?;
            match serde_json::from_str::<serde_json::Value>(captured) {
                Ok(object @ serde_json::Value::Object(_)) => Value::from(object),
                _ => return Ok(()),
            }
        }
        Step::Query => match parse_query_string(&captured.to_owned().into(), true) {
            Ok(object) => object,
            Err(_) => return Ok(()),
        },
        Step::RubyHash => {
            hash_fits(captured, bracket_depth(captured), "parse_groks")?;
            match parse_ruby_hash(captured) {
                Ok(object) => object,
                Err(_) => return Ok(()),
            }
        }
        Step::Xml => {
            // The options the filter gives vrl's parser.
            let config = ParseXmlConfig {
                include_attr: true,
                attr_prefix: Cow::Borrowed(""),
                text_key: Cow::Borrowed("value"),
                always_use_text_key: false,
                parse_bool: false,
                parse_null: false,
                parse_number: false,
            };
            match read_xml(captured, true, &config, "parse_groks")? {
                Ok(object) => object,
                Err(_) => return Ok(()),
            }
        }
        Step::KeyValue => return tokens_fit(captured, padding),
        Step::SplitRecursing { hashes } => return parts_fit(captured, *hashes),
        Step::SplitJson => return values::fits(values::mark_units(captured), "parse_groks"),
        Step::SplitQueries(delimiter) => return queries_fit(captured, delimiter.as_deref()),
        Step::SplitPairs | Step::Other => return Ok(()),
    };
    keys_fit(&parsed, 0, padding, levels)
}

/// Every part of a split is inside `text`, so its counts bound each part's.
fn parts_fit(text: &str, hashes: bool) -> Result<(), ExpressionError> {
    let openers = text.bytes().filter(|&b| matches!(b, b'{' | b'[')).count();
    if openers > MAX_DEPTH || element_starts(text) > MAX_DEPTH {
        return Err(too_deep("parse_groks"));
    }
    if hashes {
        hash_fits(text, openers, "parse_groks")?;
    }
    if text.matches("xmlns").count() > MAX_NAMESPACES {
        return Err(too_large("parse_groks"));
    }
    Ok(())
}

/// What an `array(querystring)` filter splits on, read off its debug form.
fn delimiter(array: &str) -> Option<&str> {
    let split = array.strip_suffix(", Some(Querystring))")?;
    if split.ends_with(", None") {
        return Some(",");
    }
    let (_, quoted) = split.strip_suffix("\")")?.rsplit_once("Some(\"")?;
    (!quoted.is_empty() && !quoted.contains('\\')).then_some(quoted)
}

/// How often `text`'s most common byte is in it.
fn most_common(text: &str) -> usize {
    let mut counts = [0_usize; 256];
    for byte in text.bytes() {
        counts[usize::from(byte)] += 1;
    }
    counts.into_iter().max().unwrap_or(0)
}

/// Each part of a split makes an object. Whatever byte ends a part, `text` holds
/// no more of it than of its most common one.
fn queries_fit(text: &str, delimiter: Option<&str>) -> Result<(), ExpressionError> {
    if text.len() < MAX_OBJECTS {
        return Ok(());
    }
    let ends = delimiter.map_or_else(|| most_common(text), |own| text.matches(own).count());
    if ends >= MAX_OBJECTS {
        return Err(too_many_objects("parse_groks"));
    }
    Ok(())
}

/// Fail where reading `value`'s keys as paths would nest it past the bound or
/// pad an array past it, or make too many objects over all of them. `depth` is
/// the levels above `value`.
fn keys_fit(
    value: &Value,
    depth: usize,
    padding: &mut usize,
    levels: &mut usize,
) -> Result<(), ExpressionError> {
    match value {
        Value::Object(map) => map.iter().try_for_each(|(key, under)| {
            // A key that isn't a path stays one level.
            let path = parse_value_path(key.as_str()).ok();
            let segments = path.as_ref().map_or(&[][..], |p| &p.segments);
            for segment in segments {
                if let OwnedSegment::Index(index) = segment {
                    *padding = padding.saturating_add(index.unsigned_abs());
                }
            }
            if *padding > MAX_PADDING {
                return Err(too_padded("parse_groks"));
            }
            *levels = levels.saturating_add(segments.len().saturating_sub(1));
            if *levels > MAX_OBJECTS {
                return Err(too_many_objects("parse_groks"));
            }
            let below = depth + segments.len().max(1);
            if below > MAX_DEPTH {
                return Err(too_deep("parse_groks"));
            }
            keys_fit(under, below, padding, levels)
        }),
        Value::Array(items) => {
            if depth >= MAX_DEPTH {
                return Err(too_deep("parse_groks"));
            }
            items
                .iter()
                .try_for_each(|item| keys_fit(item, depth + 1, padding, levels))
        }
        _ => Ok(()),
    }
}

/// `keyvalue` drops a key that holds a space, and a path without quotes holds
/// only field characters, `.` and brackets, so each such run bounds one key.
/// Every segment after the first follows a `.`, `[`, `]` or `"`, and only `[`,
/// digits and `]` pad an array.
fn tokens_fit(text: &str, padding: &mut usize) -> Result<(), ExpressionError> {
    for token in text.split(' ') {
        let quoted = token.contains('"');
        let ends_key = |c: char| !(quoted || c.is_ascii_alphanumeric() || "_@-.[]".contains(c));
        for run in token.split(ends_key) {
            run_fits(run, padding)?;
        }
    }
    Ok(())
}

fn run_fits(run: &str, padding: &mut usize) -> Result<(), ExpressionError> {
    let marks = run.bytes().filter(|b| b".[]\"".contains(b)).count();
    if marks >= MAX_DEPTH {
        return Err(too_deep("parse_groks"));
    }
    for after in run.split('[').skip(1) {
        let digits = after.strip_prefix('-').unwrap_or(after);
        let end = digits
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(digits.len());
        if end > 0 && digits[end..].starts_with(']') {
            let index = digits[..end].parse().unwrap_or(usize::MAX);
            *padding = padding.saturating_add(index);
        }
    }
    if *padding > MAX_PADDING {
        return Err(too_padded("parse_groks"));
    }
    Ok(())
}

pub(super) fn influxdb(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        values::within(value, call.limit, call.name)
            .and_then(|()| lines_fit(value))
            .err()
            .map(Err)
    })
}

/// The most field and tag pairs `line` makes, where every tag and every field
/// holds one of its `marks` `=`. The first space ends the tags unless it's
/// escaped, so a line with a `\` counts the space that gives the most.
fn most_pairs(line: &str, marks: usize) -> usize {
    let line = line.trim_start();
    let is_plain = !line.contains('\\') && !line.starts_with('#');
    let (mut tags, mut most) = (0_usize, 0_usize);
    for byte in line.bytes() {
        match byte {
            b'=' => tags += 1,
            b' ' => {
                most = most.max(tags.saturating_mul(marks - tags));
                if is_plain {
                    break;
                }
            }
            _ => {}
        }
    }
    most
}

/// Fail line protocol that makes too many pairs, or metrics too large together.
fn lines_fit(value: &Value) -> Result<(), ExpressionError> {
    let Some(text) = value.to_str_lossy() else {
        return Ok(());
    };
    let (mut pairs, mut bytes) = (0_usize, 0_usize);
    for line in split_lines(&text) {
        let marks = line.bytes().filter(|&b| b == b'=').count();
        pairs = pairs.saturating_add(most_pairs(line, marks));
        let metric = line.len().saturating_add(METRIC_BYTES);
        bytes = bytes.saturating_add(marks.saturating_mul(metric));
    }
    if pairs > MAX_PADDING {
        return Err(format!("parse_influxdb: more than {MAX_PADDING} field and tag pairs").into());
    }
    if bytes > MAX_BYTES {
        return Err(too_large("parse_influxdb"));
    }
    Ok(())
}

/// Run vrl's own function on `values`, each already resolved.
pub(super) fn rerun(
    compiled: &dyn Expression,
    values: impl IntoIterator<Item = (&'static str, Value)>,
    ctx: &mut Context,
) -> Resolved {
    let values = values.into_iter().map(|(name, value)| (name.into(), value));
    let mut target = TargetValue {
        value: Value::Object(values.collect()),
        metadata: Value::Object(ObjectMap::new()),
        secrets: Secrets::default(),
    };
    let mut state = RuntimeState::default();
    compiled.resolve(&mut Context::new(&mut target, &mut state, ctx.timezone()))
}

/// The expression `function` compiles for the arguments `source` gives it.
pub(super) fn capture(function: Arc<dyn Function>, source: &str) -> Option<Box<dyn Expression>> {
    let seen = Arc::new(OnceLock::new());
    let keeper: Box<dyn Function> = Box::new(Capture(function, Arc::clone(&seen)));
    vrl::compiler::compile(source, &[keeper]).ok()?;
    seen.get().cloned()
}

/// Stands in for a function and keeps the expression it compiles.
#[derive(Debug)]
struct Capture(Arc<dyn Function>, Arc<OnceLock<Box<dyn Expression>>>);

impl Function for Capture {
    fn identifier(&self) -> &'static str {
        "checked"
    }

    fn description(&self) -> &'static str {
        self.0.description()
    }

    fn category(&self) -> &'static str {
        self.0.category()
    }

    fn return_kind(&self) -> u16 {
        self.0.return_kind()
    }

    fn parameters(&self) -> &'static [Parameter] {
        self.0.parameters()
    }

    fn examples(&self) -> &'static [Example] {
        &[]
    }

    fn compile(
        &self,
        state: &TypeState,
        ctx: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let upstream = self.0.compile(state, ctx, arguments)?;
        // `capture` compiles one call for each cell, so it is empty.
        let _ = self.1.set(upstream.clone());
        Ok(upstream)
    }
}
