// Project:   dfe-transform-vrl
// File:      src/engine/bounded.rs
// Purpose:   Bounded versions of vrl functions
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! vrl functions with a bound on what one call builds.
//!
//! Each one compiles the function it replaces first, so a program's types and
//! diagnostics are that function's. Past its bound a call returns an error, and
//! below it the result is the same. `tests/integration/bounded_functions.rs`
//! holds each one to the vrl stdlib.
//!
//! A parser takes its value up to a set length (`values.rs`), and a count that
//! stands in for a parser may only count too many.

mod guards;
mod values;

pub(crate) use values::{MAX_VALUES, json_units};

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::grippo::{ParseGroks, resolves_again_alike};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use vrl::compiler::expression::{Expr, FunctionExpression, Query, Target as QueryTarget};
use vrl::compiler::function::{ArgumentList, Compiled, Example, FunctionCompileContext, Parameter};
use vrl::compiler::state::TypeState;
use vrl::compiler::value::{ValueError, VrlValueConvert};
use vrl::compiler::{Context, Expression, ExpressionError, Function, Resolved, TypeDef};
use vrl::core::encode_key_value;
use vrl::datadog_grok::parse_grok_rules::GrokRule;
use vrl::diagnostic::{DiagnosticMessage, Label, Span};
use vrl::parsing::ruby_hash::parse_ruby_hash;
use vrl::parsing::xml::{Document, Node as XmlNode, ParseXmlConfig, XML_RE, process_node};
use vrl::path::{OwnedSegment, OwnedTargetPath, OwnedValuePath};
use vrl::value::{KeyString, Kind, ObjectMap, Value, kind::Collection};

/// The most levels of nesting one call builds or reads from a record.
const MAX_DEPTH: usize = 128;
/// The most elements one `set` call adds to arrays ahead of the ones it sets.
const MAX_PADDING: usize = 100_000;
/// The most bytes one call builds.
const MAX_BYTES: usize = 32 << 20;
/// The most `xmlns` one document holds, since each element that declares a
/// namespace takes a copy of every one it inherits.
const MAX_NAMESPACES: usize = 4096;
/// The most depth times length, in bytes, one hash literal holds.
const MAX_DEPTH_BYTES: usize = 16 << 20;
/// The most objects one call builds from its value's items or the parts of its
/// keys, each weighing 8 of the values a record may hold.
const MAX_OBJECTS: usize = values::MAX_VALUES / 8;

/// The most one `parse_groks` pattern weighs once compiled, in bytes.
const MAX_PATTERN_WEIGHT: usize = 32 << 20;
/// The most a program's `parse_groks` patterns weigh together.
const MAX_PATTERNS_WEIGHT: usize = 128 << 20;

/// One bounded function's result, from the call's arguments.
type Run = fn(&Call, &mut Context) -> Resolved;

/// Functions whose run resolves the call's arguments itself.
const BOUNDED: [(&str, Run); 12] = [
    ("encode_key_value", key_value),
    ("encode_logfmt", logfmt),
    ("flatten", flatten),
    ("format_number", format_number),
    ("join", join),
    ("parse_groks", guards::groks),
    ("parse_ruby_hash", ruby_hash),
    ("parse_xml", xml),
    ("set", set),
    ("sieve", sieve),
    ("unflatten", unflatten),
    ("unnest", unnest),
];

/// Functions whose run checks the call's arguments and then runs vrl's.
const CHECKED: [(&str, Run); 7] = [
    ("parse_influxdb", guards::influxdb),
    ("parse_json", values::json),
    ("parse_yaml", yaml),
    ("replace", replace),
    ("tag_types_externally", values::entries),
    ("to_entries", values::entries),
    ("zip", zip),
];

/// `functions` with each one that has a bounded version replaced by it.
#[must_use]
pub fn bound(functions: Vec<Box<dyn Function>>) -> Vec<Box<dyn Function>> {
    functions
        .into_iter()
        .map(|upstream| {
            let name = upstream.identifier();
            let run_in = |table: &[(&str, Run)]| {
                let found = table.iter().find(|(bounded, _)| *bounded == name);
                found.map(|&(_, run)| run)
            };
            let limit = values::limit(name);
            let (run, checked) = match (run_in(&BOUNDED), run_in(&CHECKED)) {
                (Some(run), _) => (run, false),
                (None, Some(run)) => (run, true),
                (None, None) if limit.is_some() => (values::limited as Run, true),
                (None, None) => return upstream,
            };
            Box::new(Bounded {
                upstream: Arc::from(upstream),
                run,
                checked,
                limit: limit.unwrap_or(usize::MAX),
                weight: AtomicUsize::new(0),
            }) as Box<dyn Function>
        })
        .collect()
}

/// The function `upstream`, with its calls run by `run`.
#[derive(Debug)]
struct Bounded {
    upstream: Arc<dyn Function>,
    run: Run,
    /// Whether `run` checks the call's arguments and hands them to `upstream`.
    checked: bool,
    /// The longest value the function takes.
    limit: usize,
    /// What the program's `parse_groks` patterns compiled so far weigh.
    weight: AtomicUsize,
}

impl Bounded {
    /// Fail a call whose patterns take the program past a weight limit.
    fn weigh(&self, groks: &ParseGroks) -> Result<(), ExpressionError> {
        for (i, weight) in groks.weights().enumerate() {
            let weight = weight.unwrap_or(0);
            if weight > MAX_PATTERN_WEIGHT {
                let over = format!(
                    "parse_groks: pattern {i} compiles to more than {MAX_PATTERN_WEIGHT} bytes"
                );
                return Err(at_call(over));
            }
            let before = self.weight.fetch_add(weight, Ordering::Relaxed);
            if before.saturating_add(weight) > MAX_PATTERNS_WEIGHT {
                let over = format!(
                    "parse_groks: the program's patterns compile to more than {MAX_PATTERNS_WEIGHT} bytes"
                );
                return Err(at_call(over));
            }
        }
        Ok(())
    }
}

/// `message` as a compile error. The compiler moves the label to the call.
fn at_call(message: String) -> ExpressionError {
    ExpressionError::Error {
        labels: vec![Label::primary("this call", Span::default())],
        message,
        notes: Vec::new(),
    }
}

impl Function for Bounded {
    fn identifier(&self) -> &'static str {
        self.upstream.identifier()
    }

    fn description(&self) -> &'static str {
        self.upstream.description()
    }

    fn category(&self) -> &'static str {
        self.upstream.category()
    }

    fn internal_failure_reasons(&self) -> &'static [&'static str] {
        self.upstream.internal_failure_reasons()
    }

    fn return_kind(&self) -> u16 {
        self.upstream.return_kind()
    }

    fn return_rules(&self) -> &'static [&'static str] {
        self.upstream.return_rules()
    }

    fn notices(&self) -> &'static [&'static str] {
        self.upstream.notices()
    }

    fn pure(&self) -> bool {
        self.upstream.pure()
    }

    fn examples(&self) -> &'static [Example] {
        self.upstream.examples()
    }

    fn parameters(&self) -> &'static [Parameter] {
        self.upstream.parameters()
    }

    fn compile(
        &self,
        state: &TypeState,
        ctx: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let query = match self.upstream.identifier() {
            "unnest" => Some(arguments.required_query("path")?),
            _ => None,
        };
        // The compiler reports an `except` that isn't a list of constant strings.
        let except = match self.upstream.identifier() {
            "flatten" => arguments
                .optional_array("except")?
                .unwrap_or_default()
                .iter()
                .filter_map(|name| name.resolve_constant(state))
                .filter_map(|name| {
                    name.try_bytes_utf8_lossy()
                        .ok()
                        .map(|n| n.into_owned().into())
                })
                .collect(),
            _ => Vec::new(),
        };
        let (patterns, groks) = match self.upstream.identifier() {
            "parse_groks" => (
                guards::Patterns::read(state, &arguments),
                ParseGroks::build(state, &arguments),
            ),
            _ => (None, None),
        };
        let mut values: Vec<_> = self
            .upstream
            .parameters()
            .iter()
            .filter_map(|p| Some((p.keyword, arguments.optional(p.keyword)?)))
            .collect();
        // vrl resolves `pattern` after a call's other arguments.
        values.sort_by_key(|(keyword, _)| *keyword == "pattern");
        let first = values
            .first()
            .map(|(keyword, _)| arguments.required_expr(keyword));
        // A checked call resolves its arguments to check them, so where one
        // can't resolve twice the function reads the values checked.
        let steady = values
            .iter()
            .all(|(k, _)| resolves_again_alike(&arguments.required_expr(k)));
        let program = (self.checked && !steady).then(|| {
            let keywords = values.iter().map(|(k, _)| *k);
            values::source(state, &arguments, keywords)
        });
        let upstream = self.upstream.compile(state, ctx, arguments)?;
        if let Some(groks) = &groks {
            self.weigh(groks)
                .map_err(|e| Box::new(e) as Box<dyn DiagnosticMessage>)?;
        }
        let once = match program {
            None => None,
            Some(program) => {
                let capture = |source: &str| guards::capture(Arc::clone(&self.upstream), source);
                // A function that can't fail takes no `!`.
                let compiled = capture(&program).or_else(|| capture(&program.replacen('!', "", 1)));
                let failed = || {
                    let name = self.upstream.identifier();
                    let reason = format!("{name}: the function can't be run");
                    Box::new(ExpressionError::from(reason)) as Box<dyn DiagnosticMessage>
                };
                Some(compiled.ok_or_else(failed)?)
            }
        };
        let rules = patterns.and_then(|patterns| patterns.rules()).map(|rules| {
            let needed = guards::checks(&rules);
            (Arc::new(rules), needed)
        });
        Ok(Call {
            run: self.run,
            name: self.upstream.identifier(),
            limit: self.limit,
            values,
            query,
            except,
            first,
            once,
            rules,
            groks: groks.map(Arc::new),
            upstream,
        }
        .as_expr())
    }
}

/// One compiled call: its arguments, and the replaced function's expression for
/// the call's type.
#[derive(Clone, Debug)]
struct Call {
    run: Run,
    name: &'static str,
    limit: usize,
    values: Vec<(&'static str, Box<dyn Expression>)>,
    query: Option<Query>,
    except: Vec<KeyString>,
    /// The call's first argument, which a checked call reads where it is.
    first: Option<Expr>,
    /// The function compiled to read a checked call's values, where the call's
    /// arguments can't resolve twice.
    once: Option<Box<dyn Expression>>,
    /// `parse_groks`'s compiled patterns and what their filters need checked.
    rules: Option<(Arc<Vec<GrokRule>>, guards::Checks)>,
    /// `parse_groks`'s patterns on grippo, where it takes them.
    groks: Option<Arc<ParseGroks>>,
    upstream: Box<dyn Expression>,
}

impl Call {
    /// The argument's value, `None` where the call leaves it out.
    fn optional(&self, ctx: &mut Context, keyword: &str) -> Result<Option<Value>, ExpressionError> {
        self.values
            .iter()
            .find(|(k, _)| *k == keyword)
            .map(|(_, expr)| expr.resolve(ctx))
            .transpose()
    }

    /// A required argument's value. The compiler rejects a call without it.
    fn get(&self, ctx: &mut Context, keyword: &str) -> Resolved {
        Ok(self.optional(ctx, keyword)?.unwrap_or(Value::Null))
    }
}

impl FunctionExpression for Call {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        (self.run)(self, ctx)
    }

    fn type_def(&self, state: &TypeState) -> TypeDef {
        self.upstream.type_def(state)
    }
}

fn too_deep(function: &str) -> ExpressionError {
    format!("{function}: more than {MAX_DEPTH} levels of nesting").into()
}

fn too_large(function: &str) -> ExpressionError {
    format!("{function}: the result would be larger than {MAX_BYTES} bytes").into()
}

fn too_many_objects(function: &str) -> ExpressionError {
    format!("{function}: more than {MAX_OBJECTS} objects to build").into()
}

fn too_padded(function: &str) -> ExpressionError {
    format!("{function}: more than {MAX_PADDING} elements added ahead of the ones set").into()
}

/// vrl's `zip` never returns for one argument that holds no arrays.
fn zip(call: &Call, ctx: &mut Context) -> Resolved {
    let arrays = call.values.len();
    values::unless(call, ctx, |first| match first {
        Value::Array(items) if arrays == 1 && items.is_empty() => {
            Some(Ok(Value::Array(Vec::new())))
        }
        _ => None,
    })
}

/// A key's path: the value at it, and the keys under it.
#[derive(Default)]
struct Node {
    value: Option<Value>,
    under: BTreeMap<KeyString, Self>,
}

/// `map` with each key split on `separator` into nested objects. `levels` is how
/// much further the keys may nest.
fn nest(
    map: ObjectMap,
    separator: &str,
    recursive: bool,
    levels: usize,
    made: &mut usize,
) -> Result<ObjectMap, ExpressionError> {
    let mut root = Node::default();
    for (key, value) in map {
        let mut parts = key.split(separator);
        let mut node = root
            .under
            .entry(parts.next().unwrap_or("").into())
            .or_default();
        for (depth, part) in parts.enumerate() {
            if depth >= levels {
                return Err(too_deep("unflatten"));
            }
            node = match node.under.entry(part.into()) {
                Entry::Occupied(made_already) => made_already.into_mut(),
                Entry::Vacant(entry) => {
                    *made += 1;
                    if *made > MAX_OBJECTS {
                        return Err(too_many_objects("unflatten"));
                    }
                    entry.insert(Node::default())
                }
            };
        }
        node.value = Some(value);
    }
    build(root.under, separator, recursive, levels, made)
}

/// The object for `nodes`. A key that has keys under it drops its own value.
fn build(
    nodes: BTreeMap<KeyString, Node>,
    separator: &str,
    recursive: bool,
    levels: usize,
    made: &mut usize,
) -> Result<ObjectMap, ExpressionError> {
    let mut object = ObjectMap::new();
    for (key, node) in nodes {
        let value = if node.under.is_empty() {
            match node.value.unwrap_or(Value::Null) {
                Value::Object(map) if recursive => {
                    let below = levels.saturating_sub(1);
                    Value::Object(nest(map, separator, recursive, below, made)?)
                }
                value => value,
            }
        } else {
            // `nest` caps how far `under` goes, so `levels` is at least one here.
            let below = levels.saturating_sub(1);
            let under = build(node.under, separator, recursive, below, made)?;
            Value::Object(under)
        };
        object.insert(key, value);
    }
    Ok(object)
}

fn unflatten(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let separator = call.optional(ctx, "separator")?;
    let recursive = call.optional(ctx, "recursive")?;
    let separator = separator.map_or_else(
        || Ok(".".into()),
        |s| s.try_bytes_utf8_lossy().map(Cow::into_owned),
    )?;
    let recursive = recursive.map_or(Ok(true), Value::try_boolean)?;
    let map = value.try_object()?;
    if separator.is_empty() {
        return Err("unflatten: the separator must not be empty".into());
    }
    Ok(Value::Object(nest(
        map,
        &separator,
        recursive,
        MAX_DEPTH - 1,
        &mut 0,
    )?))
}

/// Fail a `path` that nests past the bound, or that pads an array of `value`
/// past it.
fn bounded_path(value: &Value, path: &OwnedValuePath) -> Result<(), ExpressionError> {
    if path.segments.len() > MAX_DEPTH {
        return Err(too_deep("set"));
    }
    let mut current = Some(value);
    let mut padding = 0_usize;
    for segment in &path.segments {
        current = match segment {
            OwnedSegment::Field(field) => current
                .and_then(Value::as_object)
                .and_then(|map| map.get(field.as_str())),
            OwnedSegment::Index(index) => {
                let array = current.and_then(Value::as_array);
                let len = array.map_or(0, <[Value]>::len);
                let needed = index
                    .unsigned_abs()
                    .saturating_add(usize::from(*index >= 0));
                padding = padding.saturating_add(needed.saturating_sub(len.saturating_add(1)));
                if padding > MAX_PADDING {
                    return Err(too_padded("set"));
                }
                let at = if *index >= 0 {
                    Some(index.unsigned_abs())
                } else {
                    len.checked_sub(index.unsigned_abs())
                };
                array.zip(at).and_then(|(array, at)| array.get(at))
            }
        };
    }
    Ok(())
}

fn set(call: &Call, ctx: &mut Context) -> Resolved {
    let path = call.get(ctx, "path")?;
    let mut value = call.get(ctx, "value")?;
    let data = call.get(ctx, "data")?;
    let segments = match path {
        Value::Array(segments) => segments,
        other => {
            return Err(ValueError::Expected {
                got: other.kind(),
                expected: Kind::array(Collection::any()) | Kind::bytes(),
            }
            .into());
        }
    };
    let path = OwnedValuePath::try_from(segments)?;
    bounded_path(&value, &path)?;
    value.insert(&path, data);
    Ok(value)
}

/// The deepest `{` or `[` nesting in a hash literal, quoted text apart.
fn bracket_depth(text: &str) -> usize {
    let (mut depth, mut deepest, mut quote) = (0_usize, 0, None);
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(_), '\\') => {
                chars.next();
            }
            (Some(open), _) if c == open => quote = None,
            (None, '"' | '\'') => quote = Some(c),
            (None, '{' | '[') => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            (None, '}' | ']') => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// Fail a hash literal `depth` levels deep that nests past the bound, or whose
/// depth times length does.
fn hash_fits(text: &str, depth: usize, function: &str) -> Result<(), ExpressionError> {
    if depth > MAX_DEPTH {
        return Err(too_deep(function));
    }
    // A literal nested less than eight deep counts as eight.
    if depth.max(8).saturating_mul(text.len()) > MAX_DEPTH_BYTES {
        let over = format!("{function}: depth times length is past {MAX_DEPTH_BYTES}");
        return Err(over.into());
    }
    Ok(())
}

fn ruby_hash(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    values::within(&value, call.limit, call.name)?;
    let text = value.try_bytes_utf8_lossy()?;
    hash_fits(&text, bracket_depth(&text), "parse_ruby_hash")?;
    parse_ruby_hash(&text)
}

/// The `<`s that a name can follow, at least one for each element.
fn element_starts(text: &str) -> usize {
    text.as_bytes()
        .windows(2)
        .filter(|w| w[0] == b'<' && !matches!(w[1], b'/' | b'!' | b'?'))
        .count()
}

/// The value of an XML document, or the parser's error, where the document stays
/// within the bounds on namespaces and depth.
fn read_xml(
    text: &str,
    trim: bool,
    config: &ParseXmlConfig<'_>,
    function: &str,
) -> Result<Result<Value, String>, ExpressionError> {
    if text.matches("xmlns").count() > MAX_NAMESPACES {
        return Err(format!("{function}: more than {MAX_NAMESPACES} namespaces declared").into());
    }
    // vrl's own trim.
    let read = if trim {
        XML_RE.replace_all(text, "><")
    } else {
        Cow::Borrowed(text)
    };
    let document = match Document::parse(&read) {
        Ok(document) => document,
        Err(e) => return Ok(Err(format!("unable to parse xml: {e}"))),
    };
    if element_starts(text) > MAX_DEPTH {
        let mut open = vec![(document.root(), 0_usize)];
        while let Some((node, depth)) = open.pop() {
            if depth > MAX_DEPTH {
                return Err(too_deep(function));
            }
            let under = node.children().filter(XmlNode::is_element);
            open.extend(under.map(|child| (child, depth + 1)));
        }
    }
    Ok(Ok(process_node(document.root(), config)))
}

fn xml(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let trim = call.optional(ctx, "trim")?;
    let include_attr = call.optional(ctx, "include_attr")?;
    let attr_prefix = call.optional(ctx, "attr_prefix")?;
    let text_key = call.optional(ctx, "text_key")?;
    let always_use_text_key = call.optional(ctx, "always_use_text_key")?;
    let parse_bool = call.optional(ctx, "parse_bool")?;
    let parse_null = call.optional(ctx, "parse_null")?;
    let parse_number = call.optional(ctx, "parse_number")?;
    values::within(&value, call.limit, call.name)?;
    let flag = |given: Option<Value>, default| given.map_or(Ok(default), Value::try_boolean);
    let name = |given: Option<Value>, default: &'static str| {
        given.map_or(Ok(Cow::Borrowed(default)), |name| {
            let name = name.try_bytes_utf8_lossy()?.into_owned();
            Ok::<_, ValueError>(Cow::Owned(name))
        })
    };
    let text = value.try_bytes_utf8_lossy()?;
    let trim = flag(trim, true)?;
    // The defaults are vrl's.
    let config = ParseXmlConfig {
        include_attr: flag(include_attr, true)?,
        attr_prefix: name(attr_prefix, "@")?,
        text_key: name(text_key, "text")?,
        always_use_text_key: flag(always_use_text_key, false)?,
        parse_bool: flag(parse_bool, true)?,
        parse_null: flag(parse_null, true)?,
        parse_number: flag(parse_number, true)?,
    };
    // The most bytes one key name adds to each element or attribute.
    let longest = config.attr_prefix.len().max(config.text_key.len());
    let named = text.bytes().filter(|&b| b == b'<' || b == b'=').count();
    if named.saturating_mul(longest) > MAX_BYTES {
        return Err(too_large("parse_xml"));
    }
    read_xml(&text, trim, &config, "parse_xml")?.map_err(Into::into)
}

fn join(call: &Call, ctx: &mut Context) -> Resolved {
    let array = call.get(ctx, "value")?;
    let separator = call.optional(ctx, "separator")?;
    let array = array.try_array()?;
    let items = array
        .iter()
        .map(Value::to_str_lossy)
        .collect::<Option<Vec<_>>>()
        .ok_or("all array items must be strings")?;
    let separator = match &separator {
        None => Cow::Borrowed(""),
        Some(value) => value.try_bytes_utf8_lossy()?,
    };
    let between = separator
        .len()
        .saturating_mul(items.len().saturating_sub(1));
    let length = items
        .iter()
        .map(|i| i.len())
        .fold(between, usize::saturating_add);
    if length > MAX_BYTES {
        return Err(too_large("join"));
    }
    Ok(items.join(&*separator).into())
}

/// The most bytes replacing `matches` matches in a value of `value` bytes builds,
/// each of the replacement's `marks` `$` standing for at most the text matched,
/// which is `covered` bytes over every match.
const fn replaced_length(
    value: usize,
    with: usize,
    marks: usize,
    matches: usize,
    covered: usize,
) -> usize {
    matches
        .saturating_mul(with)
        .saturating_add(covered.saturating_mul(marks))
        .saturating_add(value)
}

/// Whether a `replace` call stays within the bound. A count of 0 replaces
/// nothing, and an argument of the wrong type builds nothing.
fn replace_fits(value: &Value, with: &Value, count: Option<&Value>, pattern: &Value) -> bool {
    let (Some(value), Some(with)) = (value.as_bytes(), with.as_bytes()) else {
        return true;
    };
    let limit = match count {
        None => usize::MAX,
        Some(Value::Integer(0)) => return true,
        Some(Value::Integer(count)) => usize::try_from(*count).unwrap_or(usize::MAX),
        Some(_) => return true,
    };
    let marks = with.iter().map(|&b| usize::from(b == b'$')).sum();
    // Text is at most three times longer once each broken byte is U+FFFD.
    let (longest, widest) = (value.len().saturating_mul(3), with.len().saturating_mul(3));
    let most = longest.saturating_add(1).min(limit);
    // Matches are counted only where the most there could be is past the bound.
    if replaced_length(longest, widest, marks, most, longest) <= MAX_BYTES {
        return true;
    }
    let (value, with) = (
        String::from_utf8_lossy(value),
        String::from_utf8_lossy(with),
    );
    // A `$` in the replacement stands for text only where the pattern is a regex.
    let (matches, covered) = match pattern {
        Value::Regex(regex) => regex
            .find_iter(&value)
            .take(limit)
            .fold((0, 0), |(matches, covered), own| {
                (matches + 1, covered + own.len())
            }),
        other => match other.to_str_lossy() {
            Some(pattern) => (value.matches(&*pattern).take(limit).count(), 0),
            None => return true,
        },
    };
    replaced_length(value.len(), with.len(), marks, matches, covered) <= MAX_BYTES
}

fn replace(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let with = call.get(ctx, "with")?;
    let count = call.optional(ctx, "count")?;
    let pattern = call.get(ctx, "pattern")?;
    if !replace_fits(&value, &with, count.as_ref(), &pattern) {
        return Err(too_large("replace"));
    }
    let given = [("value", value), ("with", with), ("pattern", pattern)];
    let count = count.map(|count| ("count", count));
    values::run(call, given.into_iter().chain(count), ctx)
}

/// The keys a call builds are charged here as it builds them.
fn spend(budget: &mut usize, bytes: usize, function: &str) -> Result<(), ExpressionError> {
    *budget = budget
        .checked_sub(bytes)
        .ok_or_else(|| too_large(function))?;
    Ok(())
}

/// `map`'s entries, each nested object outside `except` joined into its keys.
fn join_keys(
    map: ObjectMap,
    parent: Option<&str>,
    separator: &str,
    except: &[KeyString],
    budget: &mut usize,
    out: &mut ObjectMap,
) -> Result<(), ExpressionError> {
    for (key, value) in map {
        let kept = except.contains(&key);
        let key: KeyString = match parent {
            None => key,
            Some(parent) => {
                let length = parent.len() + separator.len() + key.len();
                spend(budget, length, "flatten")?;
                format!("{parent}{separator}{key}").into()
            }
        };
        match value {
            Value::Object(under) if !kept => {
                join_keys(under, Some(&key), separator, except, budget, out)?;
            }
            value => {
                out.insert(key, value);
            }
        }
    }
    Ok(())
}

fn join_arrays(array: Vec<Value>, out: &mut Vec<Value>) {
    for value in array {
        match value {
            Value::Array(under) => join_arrays(under, out),
            value => out.push(value),
        }
    }
}

fn flatten(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let separator = call.optional(ctx, "separator")?;
    let separator = match &separator {
        None => Cow::Borrowed("."),
        Some(separator) => separator.try_bytes_utf8_lossy()?,
    };
    match value {
        Value::Array(array) => {
            let mut out = Vec::new();
            join_arrays(array, &mut out);
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let mut out = ObjectMap::new();
            let mut budget = MAX_BYTES;
            join_keys(map, None, &separator, &call.except, &mut budget, &mut out)?;
            Ok(Value::Object(out))
        }
        other => Err(ValueError::Expected {
            got: other.kind(),
            expected: Kind::array(Collection::any()) | Kind::object(Collection::any()),
        }
        .into()),
    }
}

/// The length of `text` once an encoder quotes and escapes it.
fn escaped(text: &str) -> usize {
    let added: usize = text
        .bytes()
        .map(|b| match b {
            b'\\' | b'"' => 1,
            b'\n' => 2,
            _ => 0,
        })
        .sum();
    // The quotes.
    text.len() + added + 2
}

/// The most text an encoder writes for a value that holds no others.
fn leaf_length(value: &Value) -> usize {
    match value {
        Value::Regex(regex) => escaped(regex.as_str()),
        Value::Integer(i) => i.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 2,
        // A float prints with no exponent, so its size sets its length.
        Value::Float(f) if *f == 0.0 || (1e-6..1e18).contains(&f.abs()) => 32,
        Value::Float(_) => 350,
        Value::Timestamp(_) => 40,
        other => other.to_str_lossy().map_or(5, |text| escaped(&text)),
    }
}

/// Charge what an encoder builds for `value`: the joined key of every entry,
/// and for every leaf its text and `per_pair` delimiter bytes.
fn charge_pairs(
    value: &Value,
    key_length: usize,
    per_pair: usize,
    budget: &mut usize,
    function: &str,
) -> Result<(), ExpressionError> {
    let under = |length: usize| key_length.saturating_add(length).saturating_add(1);
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                let key = under(escaped(key));
                spend(budget, key, function)?;
                charge_pairs(value, key, per_pair, budget, function)?;
            }
        }
        Value::Array(array) => {
            for (i, value) in array.iter().enumerate() {
                let digits = i.checked_ilog10().unwrap_or(0) as usize + 1;
                spend(budget, under(digits), function)?;
                charge_pairs(value, under(digits), per_pair, budget, function)?;
            }
        }
        leaf => spend(budget, per_pair.saturating_add(leaf_length(leaf)), function)?,
    }
    Ok(())
}

/// The arguments of one encoder call besides its value.
struct Encoding {
    fields: Value,
    key_value: Value,
    field: Value,
    flatten_boolean: Value,
}

fn encode(value: Value, with: Encoding, function: &str) -> Resolved {
    let fields = with
        .fields
        .try_array()?
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            v.try_bytes_utf8_lossy()
                .map(|v| KeyString::from(v.into_owned()))
                .map_err(|e| format!("invalid field value type at index {i}: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let object = value.try_object()?;
    let key_value = with.key_value.try_bytes_utf8_lossy()?;
    let field = with.field.try_bytes_utf8_lossy()?;
    let flatten_boolean = with.flatten_boolean.try_boolean()?;
    let per_pair = key_value.len().saturating_add(field.len());
    let mut budget = MAX_BYTES;
    for (key, value) in &object {
        let key = escaped(key);
        spend(&mut budget, key, function)?;
        charge_pairs(value, key, per_pair, &mut budget, function)?;
    }
    encode_key_value::to_string(&object, &fields, &key_value, &field, flatten_boolean)
        .map(Value::from)
        .map_err(|e| format!("{function}: {e}").into())
}

fn key_value(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let fields = call.optional(ctx, "fields_ordering")?;
    let key_value = call.optional(ctx, "key_value_delimiter")?;
    let field = call.optional(ctx, "field_delimiter")?;
    let flatten_boolean = call.optional(ctx, "flatten_boolean")?;
    let with = Encoding {
        fields: fields.unwrap_or_else(|| Value::Array(Vec::new())),
        key_value: key_value.unwrap_or_else(|| "=".into()),
        field: field.unwrap_or_else(|| " ".into()),
        flatten_boolean: flatten_boolean.unwrap_or(Value::Boolean(false)),
    };
    encode(value, with, "encode_key_value")
}

fn logfmt(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let fields = call.optional(ctx, "fields_ordering")?;
    let with = Encoding {
        fields: fields.unwrap_or_else(|| Value::Array(Vec::new())),
        key_value: "=".into(),
        field: " ".into(),
        flatten_boolean: Value::Boolean(true),
    };
    encode(value, with, "encode_logfmt")
}

/// What a YAML mapping holds beyond its keys and values.
const MAPPING_BYTES: usize = 512;

/// Walks a YAML document as vrl's value would be built from it, aliases
/// expanded, and builds nothing.
struct Measure<'a> {
    budget: &'a mut usize,
    spent: &'a mut bool,
}

impl Measure<'_> {
    fn charge<E: serde::de::Error>(&mut self, bytes: usize) -> Result<(), E> {
        let cost = bytes.saturating_add(size_of::<Value>());
        let Some(left) = self.budget.checked_sub(cost) else {
            *self.spent = true;
            return Err(E::custom("too large"));
        };
        *self.budget = left;
        Ok(())
    }

    const fn under(&mut self) -> Measure<'_> {
        Measure {
            budget: self.budget,
            spent: self.spent,
        }
    }
}

impl<'de> DeserializeSeed<'de> for Measure<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Measure<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("any valid YAML value")
    }

    fn visit_bool<E: serde::de::Error>(mut self, _: bool) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_i64<E: serde::de::Error>(mut self, _: i64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_i128<E: serde::de::Error>(mut self, _: i128) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_u64<E: serde::de::Error>(mut self, _: u64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_u128<E: serde::de::Error>(mut self, _: u128) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_f64<E: serde::de::Error>(mut self, _: f64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_str<E: serde::de::Error>(mut self, v: &str) -> Result<(), E> {
        self.charge(v.len())
    }

    fn visit_unit<E: serde::de::Error>(mut self) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_none<E: serde::de::Error>(mut self) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        self.charge(0)?;
        while seq.next_element_seed(self.under())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        self.charge(MAPPING_BYTES)?;
        while map.next_key_seed(Key(self.under()))?.is_some() {
            map.next_value_seed(self.under())?;
        }
        Ok(())
    }
}

/// A mapping key, which vrl keeps as its text whatever it looks like.
struct Key<'a>(Measure<'a>);

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Key<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: serde::de::Error>(mut self, v: &str) -> Result<(), E> {
        self.0.charge(v.len())
    }
}

fn yaml(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        if let Err(long) = values::within(value, call.limit, call.name) {
            return Some(Err(long));
        }
        let bytes = value.as_bytes()?;
        let text = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
        // A document with no `*` holds no alias, so it needs no measuring.
        if !text.contains(&b'*') {
            return None;
        }
        let (mut budget, mut spent) = (MAX_BYTES, false);
        let measure = Measure {
            budget: &mut budget,
            spent: &mut spent,
        };
        // An unreadable document stops this pass no later than vrl's, which reports it.
        let _ = measure.deserialize(serde_yaml_ng::Deserializer::from_slice(text));
        spent.then(|| Err(too_large("parse_yaml")))
    })
}

fn sieve(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let permitted = call.get(ctx, "permitted_characters")?;
    let single = call.optional(ctx, "replace_single")?;
    let repeated = call.optional(ctx, "replace_repeated")?;
    let value = value.try_bytes_utf8_lossy()?;
    let single = match &single {
        None => Cow::Borrowed(""),
        Some(single) => single.try_bytes_utf8_lossy()?,
    };
    let repeated = match &repeated {
        None => Cow::Borrowed(""),
        Some(repeated) => repeated.try_bytes_utf8_lossy()?,
    };
    let regex = match permitted {
        Value::Regex(regex) => regex,
        other => {
            return Err(ValueError::Expected {
                got: other.kind(),
                expected: Kind::regex(),
            }
            .into());
        }
    };
    let mut result = String::with_capacity(value.len().min(MAX_BYTES));
    let mut last_end = 0;
    for found in regex.find_iter(&value) {
        let gap = match found.start() - last_end {
            0 => "",
            1 => &*single,
            _ => &*repeated,
        };
        if result.len() + gap.len() + found.len() > MAX_BYTES {
            return Err(too_large("sieve"));
        }
        result += gap;
        result += found.as_str();
        last_end = found.end();
    }
    Ok(result.into())
}

/// About the bytes `value` holds in memory.
fn size(value: &Value) -> usize {
    let held = match value {
        Value::Object(map) => map.iter().map(|(k, v)| k.len() + size(v)).sum(),
        Value::Array(array) => array.iter().map(size).sum(),
        Value::Bytes(_) | Value::String(_) => value.to_str_lossy().map_or(0, |s| s.len()),
        _ => 0,
    };
    held + std::mem::size_of::<Value>()
}

/// One copy of `root` for each element of the array at `path`, holding that
/// element there.
fn copies(root: &Value, path: &OwnedValuePath) -> Resolved {
    let mut rest = root.clone();
    let elements = rest
        .remove(path, true)
        .ok_or(ValueError::Expected {
            got: Kind::null(),
            expected: Kind::array(Collection::any()),
        })?
        .try_array()?;
    let built = size(&rest)
        .saturating_mul(elements.len())
        .saturating_add(elements.iter().map(size).sum());
    if built > MAX_BYTES {
        return Err(too_large("unnest"));
    }
    Ok(Value::Array(
        elements
            .into_iter()
            .map(|element| {
                let mut event = rest.clone();
                event.insert(path, element);
                event
            })
            .collect(),
    ))
}

fn unnest(call: &Call, ctx: &mut Context) -> Resolved {
    let Some(query) = &call.query else {
        return call.upstream.resolve(ctx);
    };
    let path = query.path();
    match query.target() {
        QueryTarget::External(prefix) => {
            let root = OwnedTargetPath::root(*prefix);
            match ctx.target().target_get(&root) {
                Ok(Some(value)) => copies(value, path),
                _ => call.upstream.resolve(ctx),
            }
        }
        QueryTarget::Internal(variable) => {
            let value = ctx
                .state()
                .variable(variable.ident())
                .unwrap_or(&Value::Null);
            copies(value, path)
        }
        QueryTarget::Container(container) => copies(&container.resolve(ctx)?, path),
        QueryTarget::FunctionCall(function) => copies(&function.resolve(ctx)?, path),
    }
}

fn format_number(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let scale = call.optional(ctx, "scale")?;
    let grouping = call.optional(ctx, "grouping_separator")?;
    let decimal = call.optional(ctx, "decimal_separator")?;
    let number: Decimal = match value {
        Value::Integer(v) => v.into(),
        Value::Float(v) => Decimal::from_f64(*v).ok_or("format_number: the number is too large")?,
        other => {
            return Err(ValueError::Expected {
                got: other.kind(),
                expected: Kind::integer() | Kind::float(),
            }
            .into());
        }
    };
    let scale = scale.map(Value::try_integer).transpose()?;
    let grouping = grouping.map(Value::try_bytes).transpose()?;
    let decimal = decimal.map_or_else(|| Ok(".".into()), Value::try_bytes)?;

    let text = number.to_string();
    let (whole, fraction) = text
        .split_once('.')
        .map_or((text.as_str(), None), |(w, f)| (w, Some(f)));
    // A negative scale is past the bound.
    let places = match scale.map(|s| usize::try_from(s).unwrap_or(usize::MAX)) {
        Some(0) => None,
        Some(places) => Some(places),
        None => fraction.map(str::len),
    };
    let grouping = grouping.as_deref().map(String::from_utf8_lossy);
    let decimal = String::from_utf8_lossy(&decimal);
    // The stdlib's grouping: a sign counts as a digit, and a length that is a
    // multiple of three gets a leading separator.
    let start = whole.len() % 3;
    let after_start = whole.len() - start;
    let groups = grouping.as_ref().map_or(0, |separator| {
        separator.len().saturating_mul(after_start / 3)
    });
    let fractional = places.map_or(0, |places| places.saturating_add(decimal.len()));
    let length = groups
        .saturating_add(fractional)
        .saturating_add(whole.len());
    if length > MAX_BYTES {
        return Err(too_large("format_number"));
    }

    let mut out = String::with_capacity(length);
    out.push_str(&whole[..start]);
    for at in (start..whole.len()).step_by(3) {
        if let Some(separator) = &grouping {
            out.push_str(separator);
        }
        out.push_str(&whole[at..at + 3]);
    }
    if let Some(places) = places {
        let digits = fraction.unwrap_or_default();
        let kept = &digits[..digits.len().min(places)];
        out.push_str(&decimal);
        out.push_str(kept);
        out.extend(std::iter::repeat_n('0', places - kept.len()));
    }
    Ok(out.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name vrl drops or renames would leave its successor with no bound.
    #[test]
    fn every_bounded_name_is_a_vrl_function() {
        let vrl: Vec<_> = vrl::stdlib::all().iter().map(|f| f.identifier()).collect();
        let runs = BOUNDED.iter().chain(&CHECKED).map(|&(name, _)| name);
        let missing: Vec<_> = runs
            .chain(values::LIMITS.iter().map(|&(name, _)| name))
            .filter(|name| !vrl.contains(name))
            .collect();
        assert!(missing.is_empty(), "not in vrl: {missing:?}");
    }
}
