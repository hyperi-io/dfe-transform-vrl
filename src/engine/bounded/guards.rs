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
use vrl::datadog_grok::filters::array;
use vrl::datadog_grok::filters::keyvalue::KeyValueFilter;
use vrl::datadog_grok::parse_grok::parse_grok;
use vrl::datadog_grok::parse_grok_rules::{GrokRule, parse_grok_rules};
use vrl::parsing::query_string::parse_query_string;
use vrl::parsing::ruby_hash::parse_ruby_hash;
use vrl::parsing::xml::ParseXmlConfig;
use vrl::path::{OwnedSegment, parse_value_path};
use vrl::value::{KeyString, ObjectMap, Secrets, Value};

use super::{
    Call, FEW_NAMES, MAX_DEPTH, MAX_MOVED, MAX_NAMESPACES, Scale, bracket_depth, element_starts,
    hash_fits, moved, name_work, names_fit, read_xml, too_deep, too_far_back, too_large,
    too_many_objects, too_padded, values,
};

/// What one metric holds beside its measurement and tags.
const METRIC_BYTES: usize = 8 * size_of::<Value>();
/// The most field and tag pairs one `parse_influxdb` call makes.
const MAX_PAIRS: usize = 100_000;

/// `parse_groks`'s patterns and aliases, which the program fixes when it compiles.
pub(super) struct Patterns {
    pub(super) patterns: Vec<String>,
    pub(super) aliases: BTreeMap<KeyString, String>,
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
#[derive(Debug)]
enum Step {
    Json,
    Query,
    RubyHash,
    Xml,
    /// `None` where the filter's settings can't be read.
    KeyValue(Option<Box<KeyValueFilter>>),
    /// Splits the text, and hands each part to `rubyhash`. `None` where the
    /// split can't be read.
    SplitHashes(Option<Split>),
    /// The same, to `xml`.
    SplitDocuments(Option<Split>),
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

/// How an `array` filter splits its text.
#[derive(Debug)]
struct Split {
    open: Box<str>,
    close: Box<str>,
    delimiter: Box<str>,
}

impl Split {
    /// The split of an `array` around `filter`, read off its debug form.
    fn read(array: &str, filter: &str) -> Option<Self> {
        let delimiter = delimiter(array, filter)?;
        let brackets = array.strip_prefix("Array(")?;
        let (open, close) = if brackets.starts_with("None, ") {
            ("[", "]")
        } else {
            let (pair, _) = brackets.strip_prefix("Some((\"")?.split_once("\"))")?;
            pair.split_once("\", \"")?
        };
        Some(Self {
            open: unescaped(open)?.into(),
            close: unescaped(close)?.into(),
            delimiter: delimiter.into(),
        })
    }

    /// The parts vrl's filter makes of `text`, none where it can't split it.
    fn parts(&self, text: &str) -> Vec<Value> {
        let brackets = Some((&*self.open, &*self.close));
        array::parse(text, brackets, Some(&*self.delimiter)).unwrap_or_default()
    }
}

/// The `keyvalue` filter vrl compiled, read off its debug form.
fn key_value_filter(debug: &str) -> Option<KeyValueFilter> {
    let fields = debug
        .strip_prefix("KeyValue(KeyValueFilter { re_pattern: ")?
        .strip_suffix("] })")?;
    let (pattern, mut pairs) = fields.rsplit_once(", quotes: [")?;
    let mut quotes = Vec::new();
    while !pairs.is_empty() {
        let (open, rest) = shown_char(pairs.strip_prefix('(')?)?;
        let (close, rest) = shown_char(rest.strip_prefix(", ")?)?;
        quotes.push((open, close));
        let rest = rest.strip_prefix(')')?;
        pairs = rest.strip_prefix(", ").unwrap_or(rest);
    }
    Some(KeyValueFilter {
        re_pattern: pattern.parse().ok()?,
        quotes,
    })
}

/// The ASCII character whose debug form starts `text`, and what follows it.
fn shown_char(text: &str) -> Option<(char, &str)> {
    (0..=0x7f_u8)
        .map(char::from)
        .find_map(|c| Some((c, text.strip_prefix(&format!("{c:?}"))?)))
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
            "KeyValue(..)" => {
                Self::KeyValue(key_value_filter(&format!("{filter:?}")).map(Box::new))
            }
            // A split's inner filter shows only at the end of its debug form.
            "Array(..)" => {
                let array = format!("{filter:?}");
                let inner = array.trim_end_matches(')');
                if inner.ends_with("Rubyhash") {
                    Self::SplitHashes(Split::read(&array, "Rubyhash"))
                } else if inner.ends_with("Xml") {
                    Self::SplitDocuments(Split::read(&array, "Xml"))
                } else if inner.ends_with("Json") {
                    Self::SplitJson
                } else if inner.ends_with("Querystring") {
                    Self::SplitQueries(delimiter(&array, "Querystring").map(Into::into))
                } else if inner.contains("KeyValueFilter") {
                    Self::SplitPairs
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
            Self::KeyValue(_) | Self::SplitPairs => Checks::Pairs,
            Self::RubyHash | Self::SplitHashes(_) => Checks::Hashes,
            _ => Checks::Each,
        }
    }
}

/// `parse_groks`'s compiled rules, with what each field's filters do.
#[derive(Debug)]
pub(super) struct Rules {
    compiled: Vec<GrokRule>,
    /// One map a rule, by field name.
    steps: Vec<BTreeMap<String, Vec<Step>>>,
    needed: Checks,
}

impl From<Vec<GrokRule>> for Rules {
    fn from(rules: Vec<GrokRule>) -> Self {
        let steps: Vec<BTreeMap<String, Vec<Step>>> = rules
            .iter()
            .map(|rule| {
                let fields = rule.fields.iter();
                fields
                    .map(|(name, field)| {
                        (name.clone(), field.filters.iter().map(Step::of).collect())
                    })
                    .collect()
            })
            .collect();
        let needed = steps
            .iter()
            .flat_map(BTreeMap::values)
            .flatten()
            .map(Step::checks)
            .max()
            .unwrap_or(Checks::Nothing);
        Self {
            compiled: rules,
            steps,
            needed,
        }
    }
}

pub(super) fn groks(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let Some(checked) = &call.rules else {
        return Err("parse_groks: the patterns can't be checked".into());
    };
    let most = match checked.needed {
        Checks::Pairs => values::MAX_PAIR_TEXT.at(call.scale),
        Checks::Hashes => values::MAX_TREE_TEXT.at(call.scale),
        _ => call.limit,
    };
    values::within(&value, most, call.name)?;
    if let Some(parsed) = call.groks.as_ref().and_then(|groks| groks.parse(&value)) {
        return parsed;
    }
    let text = value.try_bytes_utf8_lossy()?;
    let rules = match checked.needed {
        Checks::Nothing => &checked.compiled[..],
        _ => captures_fit(checked, &text, call.scale)?,
    };
    parse_grok(&text, rules)
        .map(|object| object.parsed)
        .map_err(|e| format!("unable to parse grok: {e}").into())
}

/// Check what the first rule matching `text` captures, and give the rules from
/// that one on for `parse_grok` to run.
fn captures_fit<'a>(
    checked: &'a Rules,
    text: &str,
    scale: Scale,
) -> Result<&'a [GrokRule], ExpressionError> {
    let rules = &checked.compiled;
    for (i, (rule, steps)) in rules.iter().zip(&checked.steps).enumerate() {
        // `parse_grok` reports a match that fails.
        let Ok(found) = rule.pattern.match_against(text) else {
            return Ok(&rules[i..]);
        };
        let Some(captures) = found else {
            continue;
        };
        let mut added = Added::default();
        // A field has at most a number filter ahead of its named one, so each
        // filter is given the captured text.
        for (name, captured) in captures.iter() {
            if !captured.is_empty()
                && let Some(steps) = steps.get(name)
            {
                for step in steps {
                    filter_fits(step, captured, &mut added, scale)?;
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
    added: &mut Added,
    scale: Scale,
) -> Result<(), ExpressionError> {
    let parsed = match step {
        Step::Json => {
            values::fits(
                values::json_units(captured.as_bytes()),
                "parse_groks",
                scale,
            )?;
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
        Step::Xml => match document(captured)? {
            Ok(object) => object,
            Err(_) => return Ok(()),
        },
        Step::KeyValue(filter) => {
            let Err(over) = tokens_fit(captured, added, scale) else {
                return Ok(());
            };
            let Some(filter) = filter else {
                return Err(over);
            };
            match filter.apply_filter(&captured.into()) {
                Ok(object) => object,
                Err(_) => return Ok(()),
            }
        }
        Step::SplitHashes(split) => return hashes_fit(captured, split.as_ref()),
        Step::SplitDocuments(split) => return documents_fit(captured, split.as_ref(), scale),
        Step::SplitJson => {
            return values::fits(values::mark_units(captured), "parse_groks", scale);
        }
        Step::SplitQueries(delimiter) => {
            return queries_fit(captured, delimiter.as_deref(), scale);
        }
        Step::SplitPairs | Step::Other => return Ok(()),
    };
    keys_fit(&parsed, added, scale)
}

/// The value grok's `xml` filter gives, or its parser's error.
fn document(text: &str) -> Result<Result<Value, String>, ExpressionError> {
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
    read_xml(text, true, &config, "parse_groks")
}

/// Fail where a part of `text` is a hash literal past a bound. The text is split
/// only where the brackets of every part together pass one.
fn hashes_fit(text: &str, split: Option<&Split>) -> Result<(), ExpressionError> {
    let openers = text.bytes().filter(|&b| matches!(b, b'{' | b'[')).count();
    let whole = hash_fits(text, openers, "parse_groks");
    let (Err(_), Some(split)) = (&whole, split) else {
        return whole;
    };
    split.parts(text).iter().try_for_each(|part| {
        let part = part.to_str_lossy().unwrap_or_default();
        hash_fits(&part, bracket_depth(&part), "parse_groks")
    })
}

/// Fail where a part of `text` is a document past a bound, or all the parts
/// together hold too many names or namespaces.
fn documents_fit(text: &str, split: Option<&Split>, scale: Scale) -> Result<(), ExpressionError> {
    if text.matches("xmlns").count() > MAX_NAMESPACES {
        return Err(too_large("parse_groks", scale));
    }
    let may_be_deep = element_starts(text) > MAX_DEPTH;
    if !may_be_deep && text.len() <= FEW_NAMES {
        return Ok(());
    }
    let Some(split) = split else {
        names_fit(name_work(text), "parse_groks")?;
        return if may_be_deep {
            Err(too_deep("parse_groks"))
        } else {
            Ok(())
        };
    };
    let mut work = 0_usize;
    split.parts(text).iter().try_for_each(|part| {
        let part = part.to_str_lossy().unwrap_or_default();
        work = work.saturating_add(name_work(&part));
        names_fit(work, "parse_groks")?;
        document(&part).map(drop)
    })
}

/// The text whose debug form, inside its quotes, is `shown`.
fn unescaped(shown: &str) -> Option<String> {
    let mut out = String::with_capacity(shown.len());
    let mut rest = shown;
    while let Some((plain, escape)) = rest.split_once('\\') {
        out.push_str(plain);
        if let Some(code) = escape.strip_prefix("u{") {
            let (digits, after) = code.split_once('}')?;
            out.push(char::from_u32(u32::from_str_radix(digits, 16).ok()?)?);
            rest = after;
            continue;
        }
        let mut chars = escape.chars();
        out.push(match chars.next()? {
            '0' => '\0',
            't' => '\t',
            'r' => '\r',
            'n' => '\n',
            c => c,
        });
        rest = chars.as_str();
    }
    out.push_str(rest);
    Some(out)
}

/// What an `array` around `filter` splits on, read off its debug form.
fn delimiter(array: &str, filter: &str) -> Option<String> {
    let split = array.strip_suffix(&format!(", Some({filter}))"))?;
    if split.ends_with(", None") {
        return Some(",".to_owned());
    }
    let (_, quoted) = split.strip_suffix("\")")?.rsplit_once("Some(\"")?;
    unescaped(quoted).filter(|text| !text.is_empty())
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
fn queries_fit(text: &str, delimiter: Option<&str>, scale: Scale) -> Result<(), ExpressionError> {
    let most = scale.objects();
    if text.len() < most {
        return Ok(());
    }
    let ends = delimiter.map_or_else(|| most_common(text), |own| text.matches(own).count());
    if ends >= most {
        return Err(too_many_objects("parse_groks", scale));
    }
    Ok(())
}

/// What reading a record's keys as paths adds beside the values they hold.
#[derive(Clone, Copy, Default)]
struct Added {
    /// Array elements ahead of the ones the keys set.
    padding: usize,
    /// Objects and arrays above the last part of a key.
    objects: usize,
    /// Elements that move as negative indexes add ahead of an array's first.
    moved: usize,
}

impl Added {
    const fn with(self, other: Self) -> Self {
        Self {
            padding: self.padding.saturating_add(other.padding),
            objects: self.objects.saturating_add(other.objects),
            moved: self.moved.saturating_add(other.moved),
        }
    }

    /// The most a key's `index` adds, which is what it adds to an empty array.
    const fn index(self, index: isize) -> Self {
        let far = index.unsigned_abs();
        self.with(Self {
            padding: far,
            objects: 0,
            moved: if index < 0 { moved(0, far) } else { 0 },
        })
    }

    fn fits(self, scale: Scale) -> Result<Self, ExpressionError> {
        if self.padding > scale.padding() {
            return Err(too_padded("parse_groks", scale));
        }
        if self.objects > scale.objects() {
            return Err(too_many_objects("parse_groks", scale));
        }
        if self.moved > MAX_MOVED {
            return Err(too_far_back("parse_groks"));
        }
        Ok(self)
    }
}

/// Fail where reading `value`'s keys as paths would nest it past the bound, or
/// add too much to what the record's other keys have `added`. What the keys
/// share is worked out only where counting each on its own passes a bound.
fn keys_fit(value: &Value, added: &mut Added, scale: Scale) -> Result<(), ExpressionError> {
    let mut alone = Added::default();
    count_alone(value, 0, &mut alone)?;
    *added = added.with(alone).fits(scale).or_else(|_| {
        let mut shared = Added::default();
        count_shared(value, &mut shared);
        added.with(shared).fits(scale)
    })?;
    Ok(())
}

/// Count what each key adds on its own, and fail one that nests past the bound.
/// `depth` is the levels above `value`.
fn count_alone(value: &Value, depth: usize, added: &mut Added) -> Result<(), ExpressionError> {
    match value {
        Value::Object(map) => map.iter().try_for_each(|(key, under)| {
            // A key that isn't a path stays one level.
            let path = parse_value_path(key.as_str()).ok();
            let segments = path.as_ref().map_or(&[][..], |p| &p.segments);
            added.objects += segments.len().saturating_sub(1);
            for segment in segments {
                if let OwnedSegment::Index(index) = segment {
                    *added = added.index(*index);
                }
            }
            let below = depth + segments.len().max(1);
            if below > MAX_DEPTH {
                return Err(too_deep("parse_groks"));
            }
            count_alone(under, below, added)
        }),
        Value::Array(items) => {
            if depth >= MAX_DEPTH {
                return Err(too_deep("parse_groks"));
            }
            items
                .iter()
                .try_for_each(|item| count_alone(item, depth + 1, added))
        }
        _ => Ok(()),
    }
}

/// Count what `value`'s keys add as vrl inserts them, in order.
fn count_shared(value: &Value, added: &mut Added) {
    match value {
        Value::Object(map) => {
            let mut built = Built {
                fields: Some(BTreeMap::new()),
                items: None,
            };
            for (key, under) in map {
                match parse_value_path(key.as_str()) {
                    Ok(path) => built.insert(&path.segments, added),
                    Err(_) => built.insert(&[OwnedSegment::Field(key.clone())], added),
                }
                count_shared(under, added);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| count_shared(item, added)),
        _ => {}
    }
}

/// The containers the keys read so far have made at one path. A key that puts
/// another kind there drops them, so making them again counts again.
#[derive(Default)]
struct Built {
    fields: Option<BTreeMap<KeyString, Self>>,
    items: Option<Items>,
}

/// An array's elements by position. A negative index can add ahead of the first
/// element, so positions start at `from`.
#[derive(Default)]
struct Items {
    at: BTreeMap<isize, Built>,
    from: isize,
    to: isize,
}

impl Built {
    fn insert(&mut self, path: &[OwnedSegment], added: &mut Added) {
        let Some((first, rest)) = path.split_first() else {
            *self = Self::default();
            return;
        };
        let under = match first {
            OwnedSegment::Field(name) => {
                self.items = None;
                added.objects += usize::from(self.fields.is_none());
                let fields = self.fields.get_or_insert_default();
                fields.entry(name.clone()).or_default()
            }
            OwnedSegment::Index(index) => {
                self.fields = None;
                added.objects += usize::from(self.items.is_none());
                self.items.get_or_insert_default().reach(*index, added)
            }
        };
        under.insert(rest, added);
    }
}

impl Items {
    /// The element at `index`, the array grown to hold it.
    fn reach(&mut self, index: isize, added: &mut Added) -> &mut Built {
        let (place, grown) = if index < 0 {
            let place = self.to.saturating_add(index);
            let grown = self.from.saturating_sub(place);
            let len = usize::try_from(self.to.saturating_sub(self.from)).unwrap_or(0);
            added.moved = added
                .moved
                .saturating_add(moved(len, usize::try_from(grown).unwrap_or(0)));
            self.from = self.from.min(place);
            (place, grown)
        } else {
            let place = self.from.saturating_add(index);
            let end = place.saturating_add(1);
            let grown = end.saturating_sub(self.to);
            self.to = self.to.max(end);
            (place, grown)
        };
        let padding = usize::try_from(grown).unwrap_or(0).saturating_sub(1);
        added.padding = added.padding.saturating_add(padding);
        self.at.entry(place).or_default()
    }
}

/// Add the most the keys in `text` can, and fail where that passes a bound.
///
/// `keyvalue` drops a key that holds a space, and a path without quotes holds
/// only field characters, `.` and brackets, so each such run bounds one key.
/// Every segment after the first follows a `.`, `[`, `]` or `"`, and only `[`,
/// digits and `]` pad an array.
fn tokens_fit(text: &str, added: &mut Added, scale: Scale) -> Result<(), ExpressionError> {
    let mut most = *added;
    for token in text.split(' ') {
        let quoted = token.contains('"');
        let ends_key = |c: char| !(quoted || c.is_ascii_alphanumeric() || "_@-.[]".contains(c));
        for run in token.split(ends_key) {
            let marks = run.bytes().filter(|b| b".[]\"".contains(b)).count();
            if marks >= MAX_DEPTH {
                return Err(too_deep("parse_groks"));
            }
            most = indexes(run).fold(most, Added::index);
        }
    }
    *added = most.fits(scale)?;
    Ok(())
}

/// The indexes in `run`.
fn indexes(run: &str) -> impl Iterator<Item = isize> {
    run.split('[').skip(1).filter_map(|after| {
        let (index, _) = after.split_once(']')?;
        let digits = index.strip_prefix('-').unwrap_or(index);
        let is_index = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
        is_index.then(|| index.parse().unwrap_or(isize::MAX))
    })
}

pub(super) fn influxdb(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        values::within(value, call.limit, call.name)
            .and_then(|()| lines_fit(value, call.scale))
            .err()
            .map(Err)
    })
}

/// `text` from its first line that isn't a comment, as the parser reads it.
fn past_comments(mut text: &str) -> &str {
    loop {
        text = text.trim_start_matches([' ', '\t', '\n']);
        if !text.starts_with('#') {
            return text;
        }
        text = text.find('\n').map_or("", |end| &text[end..]);
    }
}

/// How many `=` are in `text`.
fn marks(text: &str) -> usize {
    text.bytes().filter(|&b| b == b'=').count()
}

/// The most field and tag pairs `line` makes, where every tag and every field
/// holds one `=`. The first space ends the tags unless it's escaped, so a line
/// with a `\` counts the space that gives the most.
fn most_pairs(line: &str) -> usize {
    let (marks, is_plain) = (marks(line), !line.contains('\\'));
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

/// The most bytes `line`'s metrics hold, each with a copy of the measurement and
/// tags. Those end no later than the first space without a `\` ahead of it, and
/// the fields start no earlier than the first space.
fn metric_bytes(line: &str) -> usize {
    let Some(first) = line.find(' ') else {
        return 0;
    };
    let head = line
        .match_indices(' ')
        .map(|(at, _)| at)
        .find(|&at| !line[..at].ends_with('\\'))
        .unwrap_or(line.len());
    marks(&line[first..])
        .saturating_mul(head.saturating_add(METRIC_BYTES))
        .saturating_add(line.len())
}

/// Fail line protocol that makes too many pairs, or metrics too large together.
fn lines_fit(value: &Value, scale: Scale) -> Result<(), ExpressionError> {
    let Some(text) = value.to_str_lossy() else {
        return Ok(());
    };
    let (mut pairs, mut bytes) = (0_usize, 0_usize);
    for line in split_lines(&text).map(past_comments) {
        pairs = pairs.saturating_add(most_pairs(line));
        bytes = bytes.saturating_add(metric_bytes(line));
    }
    if pairs > MAX_PAIRS {
        return Err(format!("parse_influxdb: more than {MAX_PAIRS} field and tag pairs").into());
    }
    if bytes > scale.bytes() {
        return Err(too_large("parse_influxdb", scale));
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
