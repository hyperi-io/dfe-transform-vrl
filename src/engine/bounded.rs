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
mod redact;
mod values;

pub(crate) use values::json_units;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::grippo::{ParseGroks, resolves_again_alike};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use vrl::compiler::expression::{Expr, FunctionExpression, Target as QueryTarget};
use vrl::compiler::function::{
    ArgumentList, Closure, Compiled, Example, FunctionCompileContext, Parameter, closure,
};
use vrl::compiler::state::TypeState;
use vrl::compiler::value::{ValueError, VrlValueConvert};
use vrl::compiler::{Context, Expression, ExpressionError, Function, Resolved, TypeDef};
use vrl::core::encode_key_value;
use vrl::diagnostic::{DiagnosticMessage, Label, Span};
use vrl::parsing::ruby_hash::parse_ruby_hash;
use vrl::parsing::xml::{Document, Node as XmlNode, ParseXmlConfig, XML_RE, process_node};
use vrl::path::{OwnedSegment, OwnedTargetPath, OwnedValuePath};
use vrl::value::{KeyString, Kind, ObjectMap, Value, kind::Collection};

/// The most levels of nesting one call builds or reads from a record.
const MAX_DEPTH: usize = 128;
/// The most elements that move while negative indexes add ahead of an array's
/// first, since vrl adds each one at the front.
const MAX_MOVED: usize = 50_000_000;
/// The most `xmlns` one document holds, since each element that declares a
/// namespace takes a copy of every one it inherits.
const MAX_NAMESPACES: usize = 4096;
/// The most depth times length, in bytes, one hash literal holds.
const MAX_DEPTH_BYTES: usize = 16 << 20;
/// The most bytes `parse_cef` reads to find one line's keys.
const MAX_KEY_WORK: usize = 32 << 20;
/// The most names one XML document's attributes and prefixes are compared with.
const MAX_NAME_WORK: usize = 64 << 20;
/// The most levels one YAML document's flow collections take to read.
const MAX_FLOW_WORK: usize = 64 << 20;
/// The most characters one punycode label holds. The work grows with the square.
const MAX_LABEL: usize = 256;

/// `vrl.limit_scale`, which multiplies the limits on bytes and counts. A limit
/// that is there for time stays as it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale(u8);

impl Default for Scale {
    fn default() -> Self {
        Self::new(1)
    }
}

impl Scale {
    #[must_use]
    pub const fn new(scale: u8) -> Self {
        Self(scale)
    }

    const fn of(self, limit: usize) -> usize {
        limit.saturating_mul(self.0 as usize)
    }

    /// The most values one JSON document holds, an object counting as
    /// [`values::OBJECT`].
    pub(crate) const fn values(self) -> usize {
        self.of(values::MAX_VALUES)
    }

    /// The most objects one call builds from its value's items or the parts of
    /// its keys, each weighing [`values::OBJECT`] of the values a record may hold.
    const fn objects(self) -> usize {
        self.values() / values::OBJECT
    }

    /// The most bytes one call builds.
    const fn bytes(self) -> usize {
        self.of(32 << 20)
    }

    /// The most elements one call adds to arrays ahead of the ones it sets.
    const fn padding(self) -> usize {
        self.of(100_000)
    }
}

/// The most one `parse_groks` pattern weighs once compiled, in bytes.
const MAX_PATTERN_WEIGHT: usize = 32 << 20;
/// The most a program's `parse_groks` patterns weigh together.
const MAX_PATTERNS_WEIGHT: usize = 128 << 20;

/// One bounded function's result, from the call's arguments.
type Run = fn(&Call, &mut Context) -> Resolved;

/// Functions whose run resolves the call's arguments itself.
const BOUNDED: [(&str, Run); 15] = [
    ("encode_json", json_text),
    ("encode_key_value", key_value),
    ("encode_logfmt", logfmt),
    ("flatten", flatten),
    ("format_number", format_number),
    ("join", join),
    ("parse_groks", guards::groks),
    ("parse_ruby_hash", ruby_hash),
    ("parse_xml", xml),
    ("redact", redact::redact),
    ("replace_with", replace_with),
    ("set", set),
    ("sieve", sieve),
    ("unflatten", unflatten),
    ("unnest", unnest),
];

/// Functions whose run checks the call's arguments and then runs vrl's.
const CHECKED: [(&str, Run); 10] = [
    ("decode_punycode", punycode),
    ("encode_punycode", punycode),
    ("parse_cef", cef),
    ("parse_influxdb", guards::influxdb),
    ("parse_json", values::json),
    ("parse_yaml", yaml),
    ("replace", replace),
    ("tag_types_externally", values::tag_types),
    ("to_entries", values::to_entries),
    ("zip", zip),
];

/// `functions` with each one that has a bounded version replaced by it, on
/// limits multiplied by `scale`.
#[must_use]
pub fn bound(functions: Vec<Box<dyn Function>>, scale: Scale) -> Vec<Box<dyn Function>> {
    functions
        .into_iter()
        .map(|upstream| {
            let name = upstream.identifier();
            let run_in = |table: &[(&str, Run)]| {
                let found = table.iter().find(|(bounded, _)| *bounded == name);
                found.map(|&(_, run)| run)
            };
            let limit = values::limit(name, scale);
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
                scale,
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
    scale: Scale,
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

    fn return_kind(&self) -> u16 {
        self.upstream.return_kind()
    }

    fn examples(&self) -> &'static [Example] {
        self.upstream.examples()
    }

    fn parameters(&self) -> &'static [Parameter] {
        self.upstream.parameters()
    }

    fn closure(&self) -> Option<closure::Definition> {
        self.upstream.closure()
    }

    fn compile(
        &self,
        state: &TypeState,
        ctx: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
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
        let patterns = match self.upstream.identifier() {
            "parse_groks" => guards::Patterns::read(state, &arguments),
            _ => None,
        };
        let groks = patterns
            .as_ref()
            .and_then(|read| ParseGroks::build(&read.patterns, &read.aliases));
        let written = match self.upstream.identifier() {
            "redact" => redact::Written::read(state, &arguments),
            _ => None,
        };
        let mut values: Vec<_> = self
            .upstream
            .parameters()
            .iter()
            .filter(|p| arguments.optional(p.keyword).is_some())
            .map(|p| (p.keyword, arguments.required_expr(p.keyword)))
            .collect();
        // vrl resolves `pattern` after a call's other arguments.
        values.sort_by_key(|(keyword, _)| *keyword == "pattern");
        // A checked call resolves its arguments to check them, so where one
        // can't resolve twice the function reads the values checked.
        let steady = values.iter().all(|(_, expr)| resolves_again_alike(expr));
        let program = (self.checked && !steady).then(|| {
            let keywords = values.iter().map(|(k, _)| *k);
            values::source(state, &arguments, keywords)
        });
        let closure = arguments.optional_closure().cloned();
        let upstream = self.upstream.compile(state, ctx, arguments)?;
        if let Some(groks) = &groks {
            self.weigh(groks)
                .map_err(|e| Box::new(e) as Box<dyn DiagnosticMessage>)?;
        }
        let failed = || {
            let name = self.upstream.identifier();
            let reason = format!("{name}: the function can't be run");
            Box::new(ExpressionError::from(reason)) as Box<dyn DiagnosticMessage>
        };
        let once = match program {
            None => None,
            Some(program) => {
                let capture = |source: &str| guards::capture(Arc::clone(&self.upstream), source);
                // A function that can't fail takes no `!`.
                let compiled = capture(&program).or_else(|| capture(&program.replacen('!', "", 1)));
                Some(compiled.ok_or_else(failed)?)
            }
        };
        let redaction = match written {
            None => None,
            Some(written) => {
                let built = redact::Stages::build(&self.upstream, &written);
                Some(Arc::new(built.ok_or_else(failed)?))
            }
        };
        let rules = patterns.and_then(|patterns| patterns.rules());
        Ok(Call {
            run: self.run,
            name: self.upstream.identifier(),
            limit: self.limit,
            scale: self.scale,
            values,
            closure,
            except,
            once,
            rules: rules.map(|rules| Arc::new(rules.into())),
            groks: groks.map(Arc::new),
            redaction,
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
    scale: Scale,
    /// The arguments given, the one a checked call checks first.
    values: Vec<(&'static str, Expr)>,
    /// The block `replace_with` runs on each match.
    closure: Option<Closure>,
    except: Vec<KeyString>,
    /// The function compiled to read a checked call's values, where the call's
    /// arguments can't resolve twice.
    once: Option<Box<dyn Expression>>,
    /// `parse_groks`'s compiled patterns and what their filters need checked.
    rules: Option<Arc<guards::Rules>>,
    /// `parse_groks`'s patterns on grippo, where it takes them.
    groks: Option<Arc<ParseGroks>>,
    /// `redact`'s patterns, one vrl call each.
    redaction: Option<Arc<redact::Stages>>,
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

/// Optional text, or its default.
fn text_or<'a>(given: Option<&'a Value>, default: &'a str) -> Result<Cow<'a, str>, ValueError> {
    given.map_or(Ok(Cow::Borrowed(default)), Value::try_bytes_utf8_lossy)
}

fn too_deep(function: &str) -> ExpressionError {
    format!("{function}: more than {MAX_DEPTH} levels of nesting").into()
}

fn too_large(function: &str, scale: Scale) -> ExpressionError {
    let most = scale.bytes();
    format!("{function}: the result would be larger than {most} bytes").into()
}

fn too_many_objects(function: &str, scale: Scale) -> ExpressionError {
    let most = scale.objects();
    format!("{function}: more than {most} objects to build").into()
}

fn too_padded(function: &str, scale: Scale) -> ExpressionError {
    let most = scale.padding();
    format!("{function}: more than {most} elements added ahead of the ones set").into()
}

fn too_far_back(function: &str) -> ExpressionError {
    format!("{function}: a negative index is too far ahead of an array's first element").into()
}

/// How many elements move when `added` go in one at a time ahead of `len`.
const fn moved(len: usize, added: usize) -> usize {
    let own = added.saturating_mul(added.saturating_sub(1)) / 2;
    added.saturating_mul(len).saturating_add(own)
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

/// The objects one `unflatten` call has made.
struct Made {
    objects: usize,
    scale: Scale,
}

/// `map` with each key split on `separator` into nested objects. `levels` is how
/// much further the keys may nest.
fn nest(
    map: ObjectMap,
    separator: &str,
    recursive: bool,
    levels: usize,
    made: &mut Made,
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
            // The first key under a node makes it an object.
            if node.under.is_empty() {
                made.objects += 1;
                if made.objects > made.scale.objects() {
                    return Err(too_many_objects("unflatten", made.scale));
                }
            }
            node = node.under.entry(part.into()).or_default();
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
    made: &mut Made,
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
    let separator = text_or(separator.as_ref(), ".")?;
    let recursive = recursive.map_or(Ok(true), Value::try_boolean)?;
    let map = value.try_object()?;
    if separator.is_empty() {
        return Err("unflatten: the separator must not be empty".into());
    }
    let mut made = Made {
        objects: 0,
        scale: call.scale,
    };
    let nested = nest(map, &separator, recursive, MAX_DEPTH - 1, &mut made)?;
    Ok(Value::Object(nested))
}

/// Fail a `path` that nests past the bound, or that pads the arrays of `value`
/// past one.
fn bounded_path(value: &Value, path: &OwnedValuePath, scale: Scale) -> Result<(), ExpressionError> {
    if path.segments.len() > MAX_DEPTH {
        return Err(too_deep("set"));
    }
    let mut current = Some(value);
    let (mut padding, mut shifted) = (0_usize, 0_usize);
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
                if padding > scale.padding() {
                    return Err(too_padded("set", scale));
                }
                if *index < 0 {
                    shifted = shifted.saturating_add(moved(len, needed.saturating_sub(len)));
                }
                if shifted > MAX_MOVED {
                    return Err(too_far_back("set"));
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
    bounded_path(&value, &path, call.scale)?;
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

/// The longest document that can't pass [`MAX_NAME_WORK`], since an attribute is
/// five bytes or more.
const FEW_NAMES: usize = 32 << 10;

/// The names compared to read `text` as XML. Each attribute is compared with the
/// ones ahead of it on its element, and each element and prefix with the
/// namespaces in scope.
fn name_work(text: &str) -> usize {
    let mut work = 0_usize;
    // The namespaces in scope in each open element.
    let mut scopes = Vec::new();
    let mut rest = text;
    while let Some((_, markup)) = rest.split_once('<') {
        let skipped = [("!--", "-->"), ("![CDATA[", "]]>"), ("?", "?>")]
            .into_iter()
            .find_map(|(open, close)| Some((markup.strip_prefix(open)?, close)));
        if let Some((inside, close)) = skipped {
            rest = inside.split_once(close).map_or("", |(_, after)| after);
            continue;
        }
        let (mut attributes, mut prefixes) = (0_usize, 0_usize);
        let (mut quote, mut end) = (None, markup.len());
        for (at, b) in markup.bytes().enumerate() {
            match (quote, b) {
                (Some(open), _) => quote = (b != open).then_some(open),
                (None, b'"' | b'\'') => quote = Some(b),
                (None, b'=') => attributes += 1,
                (None, b':') => prefixes += 1,
                (None, b'>') => {
                    end = at;
                    break;
                }
                _ => {}
            }
        }
        let (tag, after) = markup.split_at(end);
        rest = after;
        if tag.starts_with('/') {
            scopes.pop();
            continue;
        }
        let inherited = scopes.last().copied().unwrap_or(0_usize);
        let scope = inherited + tag.matches("xmlns").count();
        if !tag.ends_with('/') {
            scopes.push(scope);
        }
        work = work
            .saturating_add(attributes.saturating_mul(attributes))
            .saturating_add((prefixes + 1).saturating_mul(scope));
    }
    work
}

fn names_fit(work: usize, function: &str) -> Result<(), ExpressionError> {
    if work > MAX_NAME_WORK {
        return Err(format!("{function}: too many attributes on an element, or prefixes").into());
    }
    Ok(())
}

fn namespaces_fit(text: &str, function: &str) -> Result<(), ExpressionError> {
    if text.matches("xmlns").count() > MAX_NAMESPACES {
        return Err(format!("{function}: more than {MAX_NAMESPACES} namespaces declared").into());
    }
    Ok(())
}

/// The value of an XML document, or the parser's error, where the document stays
/// within the bounds on names, namespaces and depth.
fn read_xml(
    text: &str,
    trim: bool,
    config: &ParseXmlConfig<'_>,
    function: &str,
) -> Result<Result<Value, String>, ExpressionError> {
    namespaces_fit(text, function)?;
    // vrl's own trim.
    let read = if trim {
        XML_RE.replace_all(text, "><")
    } else {
        Cow::Borrowed(text)
    };
    if read.len() > FEW_NAMES {
        names_fit(name_work(&read), function)?;
    }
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
    let text = value.try_bytes_utf8_lossy()?;
    let trim = flag(trim, true)?;
    // The defaults are vrl's.
    let config = ParseXmlConfig {
        include_attr: flag(include_attr, true)?,
        attr_prefix: text_or(attr_prefix.as_ref(), "@")?,
        text_key: text_or(text_key.as_ref(), "text")?,
        always_use_text_key: flag(always_use_text_key, false)?,
        parse_bool: flag(parse_bool, true)?,
        parse_null: flag(parse_null, true)?,
        parse_number: flag(parse_number, true)?,
    };
    // The most bytes one key name adds to each element or attribute.
    let longest = config.attr_prefix.len().max(config.text_key.len());
    let named = text.bytes().filter(|&b| b == b'<' || b == b'=').count();
    if named.saturating_mul(longest) > call.scale.bytes() {
        return Err(too_large("parse_xml", call.scale));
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
    let separator = text_or(separator.as_ref(), "")?;
    let between = separator
        .len()
        .saturating_mul(items.len().saturating_sub(1));
    let length = items
        .iter()
        .map(|i| i.len())
        .fold(between, usize::saturating_add);
    if length > call.scale.bytes() {
        return Err(too_large("join", call.scale));
    }
    Ok(items.join(&*separator).into())
}

/// The most bytes replacing `matches` matches in a value of `value` bytes builds,
/// each of the replacement's `marks` `$` standing for at most the text matched.
/// That is `covered` bytes over every match, which the result leaves out.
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
        .saturating_add(value.saturating_sub(covered))
}

/// Whether a `replace` call builds no more than `most` bytes. A count of 0
/// replaces nothing, and an argument of the wrong type builds nothing.
fn replace_fits(
    value: &Value,
    with: &Value,
    count: Option<&Value>,
    pattern: &Value,
    most: usize,
) -> bool {
    let (Some(value), Some(with)) = (value.as_bytes(), with.as_bytes()) else {
        return true;
    };
    let limit = match count {
        None => usize::MAX,
        // A negative count replaces every match.
        Some(Value::Integer(count)) if *count != 0 => usize::try_from(*count).unwrap_or(usize::MAX),
        Some(_) => return true,
    };
    let marks: usize = with.iter().map(|&b| usize::from(b == b'$')).sum();
    // Text is at most three times longer once each broken byte is U+FFFD.
    let (longest, widest) = (value.len().saturating_mul(3), with.len().saturating_mul(3));
    let matches = longest.saturating_add(1).min(limit);
    // Matches are counted only where the most there could be is past the bound.
    let expanded = longest.saturating_mul(marks.saturating_add(1));
    if replaced_length(expanded, widest, 0, matches, 0) <= most {
        return true;
    }
    let (value, with) = (
        String::from_utf8_lossy(value),
        String::from_utf8_lossy(with),
    );
    // A `$` in the replacement stands for text only where the pattern is a regex.
    let (marks, matches, covered) = match pattern {
        Value::Regex(regex) => {
            let own = regex.find_iter(&value).take(limit).map(|own| own.len());
            let (matches, covered) = own.fold((0, 0), |(n, sum), len| (n + 1, sum + len));
            (marks, matches, covered)
        }
        other => match other.to_str_lossy() {
            Some(pattern) => {
                let matches = value.matches(&*pattern).take(limit).count();
                (0, matches, matches * pattern.len())
            }
            None => return true,
        },
    };
    replaced_length(value.len(), with.len(), marks, matches, covered) <= most
}

fn replace(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let with = call.get(ctx, "with")?;
    let count = call.optional(ctx, "count")?;
    let pattern = call.get(ctx, "pattern")?;
    let most = call.scale.bytes();
    if !replace_fits(&value, &with, count.as_ref(), &pattern, most) {
        return Err(too_large("replace", call.scale));
    }
    let given = [("value", value), ("with", with), ("pattern", pattern)];
    let count = count.map(|count| ("count", count));
    values::run(call, given.into_iter().chain(count), ctx)
}

/// The bytes one call has left to build, charged as it builds them.
struct Budget {
    left: usize,
    function: &'static str,
    scale: Scale,
}

impl Budget {
    const fn new(call: &Call) -> Self {
        Self {
            left: call.scale.bytes(),
            function: call.name,
            scale: call.scale,
        }
    }

    fn spend(&mut self, bytes: usize) -> Result<(), ExpressionError> {
        self.left = self
            .left
            .checked_sub(bytes)
            .ok_or_else(|| too_large(self.function, self.scale))?;
        Ok(())
    }
}

/// The fields vrl gives `replace_with`'s block beside the named groups.
const WHOLE_MATCH: &str = "string";
const GROUPS: &str = "captures";

/// vrl's `replace_with`, its result charged as each match is replaced.
fn replace_with(call: &Call, ctx: &mut Context) -> Resolved {
    let Some(block) = &call.closure else {
        return call.upstream.resolve(ctx);
    };
    let value = call.get(ctx, "value")?;
    let Value::Regex(pattern) = call.get(ctx, "pattern")? else {
        return Err("failed to resolve regex".into());
    };
    let names = pattern.capture_names();
    let is_taken = |name: &str| name == WHOLE_MATCH || name == GROUPS;
    if names.clone().flatten().any(is_taken) {
        return Err(r#"Capture group cannot be named "string" or "captures""#.into());
    }
    let count = call.optional(ctx, "count")?;
    let text = value.try_bytes_utf8_lossy()?;
    let limit = match count.map_or(Ok(-1), Value::try_integer)? {
        0 => return Ok(value),
        // A negative count replaces every match.
        count => usize::try_from(count).unwrap_or(usize::MAX),
    };
    let runner = closure::Runner::new(&block.variables, |ctx| block.block.resolve(ctx));
    let mut budget = Budget::new(call);
    let mut replaced = String::with_capacity(text.len().min(call.scale.bytes()));
    let mut last_end = 0;
    for captures in pattern.captures_iter(&text).take(limit) {
        let Some(whole) = captures.get(0) else {
            continue;
        };
        let mut given = ObjectMap::from([(WHOLE_MATCH.into(), whole.as_str().into())]);
        let mut groups = Vec::with_capacity(captures.len() - 1);
        for (group, name) in captures.iter().zip(names.clone()).skip(1) {
            let group = group.map_or(Value::Null, |group| group.as_str().into());
            if let Some(name) = name {
                given.insert(name.into(), group.clone());
            }
            groups.push(group);
        }
        given.insert(GROUPS.into(), groups.into());
        let mut with = Value::Object(given);
        runner.map_value(ctx, &mut with)?;
        let with = with.try_bytes_utf8_lossy()?;
        let kept = &text[last_end..whole.start()];
        budget.spend(kept.len() + with.len())?;
        replaced.push_str(kept);
        replaced.push_str(&with);
        last_end = whole.end();
    }
    let kept = &text[last_end..];
    budget.spend(kept.len())?;
    replaced.push_str(kept);
    Ok(replaced.into())
}

/// `map`'s entries, each nested object outside `except` joined into its keys.
fn join_keys(
    map: ObjectMap,
    parent: Option<&str>,
    separator: &str,
    except: &[KeyString],
    budget: &mut Budget,
    out: &mut ObjectMap,
) -> Result<(), ExpressionError> {
    for (key, value) in map {
        let kept = except.contains(&key);
        let key: KeyString = match parent {
            None => key,
            Some(parent) => {
                let length = parent.len() + separator.len() + key.len();
                budget.spend(length)?;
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
    let separator = text_or(separator.as_ref(), ".")?;
    match value {
        Value::Array(array) => {
            let mut out = Vec::new();
            join_arrays(array, &mut out);
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let mut out = ObjectMap::new();
            let mut budget = Budget::new(call);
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
    budget: &mut Budget,
) -> Result<(), ExpressionError> {
    let under = |length: usize| key_length.saturating_add(length).saturating_add(1);
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                let key = under(escaped(key));
                budget.spend(key)?;
                charge_pairs(value, key, per_pair, budget)?;
            }
        }
        Value::Array(array) => {
            for (i, value) in array.iter().enumerate() {
                let digits = i.checked_ilog10().unwrap_or(0) as usize + 1;
                budget.spend(under(digits))?;
                charge_pairs(value, under(digits), per_pair, budget)?;
            }
        }
        leaf => budget.spend(per_pair.saturating_add(leaf_length(leaf)))?,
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

fn encode(value: Value, with: Encoding, call: &Call) -> Resolved {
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
    let mut budget = Budget::new(call);
    for (key, value) in &object {
        let key = escaped(key);
        budget.spend(key)?;
        charge_pairs(value, key, per_pair, &mut budget)?;
    }
    encode_key_value::to_string(&object, &fields, &key_value, &field, flatten_boolean)
        .map(Value::from)
        .map_err(|e| format!("{}: {e}", call.name).into())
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
    encode(value, with, call)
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
    encode(value, with, call)
}

/// Text of up to `most` bytes, where writing more fails.
struct Capped {
    text: Vec<u8>,
    most: usize,
}

impl io::Write for Capped {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.text.len().saturating_add(bytes.len()) > self.most {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.text.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `encode_json`, stopped where its text passes the limit.
fn json_text(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let pretty = call.optional(ctx, "pretty")?;
    let mut out = Capped {
        text: Vec::new(),
        most: call.scale.bytes(),
    };
    let written = if pretty.map_or(Ok(false), Value::try_boolean)? {
        serde_json::to_writer_pretty(&mut out, &value)
    } else {
        serde_json::to_writer(&mut out, &value)
    };
    // A `Value` always has a JSON form, so only the limit fails the write.
    written.map_err(|_| too_large("encode_json", call.scale))?;
    Ok(Value::Bytes(out.text.into()))
}

/// What a YAML mapping holds beyond its keys and values, once it has one.
const MAPPING_BYTES: usize = 512;
/// The most one byte of YAML comes to where no alias repeats it. The shortest
/// mapping, `{a},`, is a mapping, a key and a null in four bytes.
const YAML_BYTE: usize = (MAPPING_BYTES + 3 * size_of::<Value>() + 1).div_ceil(4);

/// Walks a YAML document as vrl's value would be built from it, aliases
/// expanded, and builds nothing.
struct Measure<'a> {
    budget: &'a mut usize,
    spent: &'a mut bool,
}

impl Measure<'_> {
    /// Charge a value and the `bytes` of its text.
    fn charge<E: serde::de::Error>(&mut self, bytes: usize) -> Result<(), E> {
        self.hold(bytes.saturating_add(size_of::<Value>()))
    }

    fn hold<E: serde::de::Error>(&mut self, bytes: usize) -> Result<(), E> {
        let Some(left) = self.budget.checked_sub(bytes) else {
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

    fn visit_u64<E: serde::de::Error>(mut self, _: u64) -> Result<(), E> {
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

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        self.charge(0)?;
        while seq.next_element_seed(self.under())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        self.charge(0)?;
        let mut is_first = true;
        while map.next_key_seed(Key(self.under()))?.is_some() {
            if std::mem::take(&mut is_first) {
                self.hold(MAPPING_BYTES)?;
            }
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

/// The flow collections open in a YAML document, never fewer than its scanner
/// has, and the levels it reads for them.
#[derive(Default)]
struct Flow {
    open: usize,
    work: usize,
}

impl Flow {
    /// Charge `b` where it's a mark, which can cost one for each collection open
    /// around it. A closer ends one only where it `lowers`.
    const fn mark(&mut self, b: u8, lowers: bool) {
        match b {
            b'[' | b'{' => {
                self.open += 1;
                self.work = self.work.saturating_add(self.open);
            }
            b']' | b'}' => {
                self.work = self.work.saturating_add(self.open);
                if lowers {
                    self.open = self.open.saturating_sub(1);
                }
            }
            b',' | b':' => self.work = self.work.saturating_add(self.open),
            _ => {}
        }
    }
}

/// Whether libyaml ends a line at `c`.
const fn is_break(c: char) -> bool {
    matches!(c, '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

const fn is_gap(c: char) -> bool {
    matches!(c, ' ' | '\t') || is_break(c)
}

/// `text` past the end of the scalar that `quote` opened. A `''` reads as one
/// scalar's end and the next one's start.
fn past_quoted(text: &str, quote: char) -> &str {
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == quote {
            break;
        }
        if c == '\\' && quote == '"' {
            chars.next();
        }
    }
    chars.as_str()
}

/// `text` past the plain scalar it starts with, inside a flow collection.
fn past_plain(text: &str) -> &str {
    let (mut chars, mut last) = (text.chars(), '\0');
    loop {
        let rest = chars.as_str();
        let Some(c) = chars.next() else {
            return rest;
        };
        let is_end = match c {
            ',' | '[' | ']' | '{' | '}' => true,
            ':' => chars.clone().next().is_none_or(is_gap),
            '#' => is_gap(last),
            _ => false,
        };
        if is_end {
            return rest;
        }
        last = c;
    }
}

/// Read `text` token by token as libyaml does, and give what's left from the
/// first token that isn't in a flow collection.
fn past_flow<'a>(text: &'a str, flow: &mut Flow) -> &'a str {
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        let after = &rest[c.len_utf8()..];
        let past = |end: Option<usize>| end.map_or("", |end| &after[end..]);
        rest = match c {
            _ if is_gap(c) => after,
            '#' => past(after.find(is_break)),
            '[' | '{' | ']' | '}' => {
                flow.mark(rest.as_bytes()[0], true);
                after
            }
            // libyaml skips a byte order mark only where it starts a line.
            '\u{feff}' => return rest,
            _ if flow.open == 0 => return rest,
            ',' | ':' => {
                flow.mark(rest.as_bytes()[0], true);
                after
            }
            '?' => after,
            '"' | '\'' => past_quoted(after, c),
            '!' if after.starts_with('<') => past(after.find('>').map(|end| end + 1)),
            '!' => past(after.find(|c: char| is_gap(c) || ",[]{}".contains(c))),
            '&' | '*' => after
                .trim_start_matches(|c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-')),
            _ => past_plain(rest),
        };
    }
    rest
}

/// The levels YAML's scanner reads for `text`'s flow collections, or more. A
/// closer that may be in a scalar, a comment or a tag ends no collection.
fn flow_work(text: &[u8]) -> usize {
    let count = |marks: &[u8]| text.iter().filter(|b| marks.contains(b)).count();
    let most = count(b"[{").saturating_mul(count(b"[]{},:"));
    if most <= MAX_FLOW_WORK {
        return most;
    }
    let mut flow = Flow::default();
    let (rest, mut lowers) = std::str::from_utf8(text).map_or((text, false), |text| {
        let rest = past_flow(text, &mut flow);
        (rest.as_bytes(), flow.open == 0)
    });
    for &b in rest {
        // Any of these could start a token that holds a closer.
        lowers &= !matches!(b, b'"' | b'\'' | b'#' | b'!');
        flow.mark(b, lowers);
    }
    flow.work
}

fn yaml(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        if let Err(long) = values::within(value, call.limit, call.name) {
            return Some(Err(long));
        }
        let bytes = value.as_bytes()?;
        let text = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
        if flow_work(text) > MAX_FLOW_WORK {
            let over = format!("{}: nested too deep for its length", call.name);
            return Some(Err(over.into()));
        }
        // An alias needs an anchor, so a document without both needs no measuring.
        if !text.contains(&b'*') || !text.contains(&b'&') {
            return None;
        }
        let most = call.scale.bytes().max(text.len().saturating_mul(YAML_BYTE));
        let (mut budget, mut spent) = (most, false);
        let measure = Measure {
            budget: &mut budget,
            spent: &mut spent,
        };
        // An unreadable document stops this pass no later than vrl's, which reports it.
        let _ = measure.deserialize(serde_yaml_ng::Deserializer::from_slice(text));
        spent.then(|| Err(too_large("parse_yaml", call.scale)))
    })
}

/// The bytes vrl reads to find the keys in `text`. It looks for one at each space
/// and `|`, past the rest of that run and on to the next space, `=` or `\`.
fn key_work(text: &[u8]) -> usize {
    let (mut work, mut stop) = (0_usize, text.len());
    // Where the search from any part of the run being read ends.
    let mut run = None;
    for (at, b) in text.iter().enumerate().rev() {
        if matches!(b, b' ' | b'|') {
            let end = *run.get_or_insert(stop);
            work = work.saturating_add(end - at);
        } else {
            run = None;
        }
        if matches!(b, b' ' | b'=' | b'\\') {
            stop = at;
        }
    }
    work
}

fn cef(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        if let Err(long) = values::within(value, call.limit, call.name) {
            return Some(Err(long));
        }
        (key_work(value.as_bytes()?) > MAX_KEY_WORK).then(|| {
            let over = format!("{}: too many spaces or `|` for its length", call.name);
            Err(over.into())
        })
    })
}

/// `encode_punycode` and `decode_punycode`, on labels within the length limit. An
/// ASCII label without the prefix can be any length.
fn punycode(call: &Call, ctx: &mut Context) -> Resolved {
    values::unless(call, ctx, |value| {
        let text = value.to_str_lossy()?;
        let is_coded = |label: &str| {
            let prefix = label.as_bytes().get(..4);
            !label.is_ascii() || prefix.is_some_and(|p| p.eq_ignore_ascii_case(b"xn--"))
        };
        let is_long = |label: &str| is_coded(label) && label.chars().count() > MAX_LABEL;
        text.split('.').any(is_long).then(|| {
            let over = format!("{}: a label over {MAX_LABEL} characters", call.name);
            Err(over.into())
        })
    })
}

fn sieve(call: &Call, ctx: &mut Context) -> Resolved {
    let value = call.get(ctx, "value")?;
    let permitted = call.get(ctx, "permitted_characters")?;
    let single = call.optional(ctx, "replace_single")?;
    let repeated = call.optional(ctx, "replace_repeated")?;
    let value = value.try_bytes_utf8_lossy()?;
    let single = text_or(single.as_ref(), "")?;
    let repeated = text_or(repeated.as_ref(), "")?;
    let regex = permitted.try_regex()?;
    let most = call.scale.bytes();
    let mut result = String::with_capacity(value.len().min(most));
    let mut last_end = 0;
    for found in regex.find_iter(&value) {
        let gap = match found.start() - last_end {
            0 => "",
            1 => &*single,
            _ => &*repeated,
        };
        if result.len() + gap.len() + found.len() > most {
            return Err(too_large("sieve", call.scale));
        }
        result += gap;
        result += found.as_str();
        last_end = found.end();
    }
    Ok(result.into())
}

/// The room an object's first node has for keys and values.
const NODE_BYTES: usize = 11 * (size_of::<KeyString>() + size_of::<Value>());

/// About the bytes `value` holds in memory.
fn size(value: &Value) -> usize {
    let held = match value {
        Value::Object(map) if map.is_empty() => 0,
        Value::Object(map) => map.iter().fold(NODE_BYTES, |held, (k, v)| {
            held + size_of::<KeyString>() + k.len() + size(v)
        }),
        Value::Array(array) => array.iter().map(size).sum(),
        text => text.as_bytes().map_or(0, bytes::Bytes::len),
    };
    held + std::mem::size_of::<Value>()
}

/// One copy of `root` for each element of the array at `path`, holding that
/// element there.
fn copies(root: &Value, path: &OwnedValuePath, scale: Scale) -> Resolved {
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
    if built > scale.bytes() {
        return Err(too_large("unnest", scale));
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
    let Some((_, Expr::Query(query))) = call.values.first() else {
        return call.upstream.resolve(ctx);
    };
    let path = query.path();
    match query.target() {
        QueryTarget::External(prefix) => {
            let root = OwnedTargetPath::root(*prefix);
            match ctx.target().target_get(&root) {
                Ok(Some(value)) => copies(value, path, call.scale),
                _ => call.upstream.resolve(ctx),
            }
        }
        QueryTarget::Internal(variable) => {
            let value = ctx
                .state()
                .variable(variable.ident())
                .unwrap_or(&Value::Null);
            copies(value, path, call.scale)
        }
        QueryTarget::Container(container) => copies(&container.resolve(ctx)?, path, call.scale),
        QueryTarget::FunctionCall(function) => copies(&function.resolve(ctx)?, path, call.scale),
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
    if length > call.scale.bytes() {
        return Err(too_large("format_number", call.scale));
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
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::engine::compiler::compile_vrl;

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

    /// A pattern of `fields` fields, and its weight.
    fn pattern_of(fields: usize) -> (String, usize) {
        let fields: Vec<String> = (0..fields).map(|i| format!("%{{WORD:f{i}}}")).collect();
        let pattern = fields.join(" ");
        let groks = ParseGroks::build(std::slice::from_ref(&pattern), &BTreeMap::new()).unwrap();
        (pattern, groks.weights().next().flatten().unwrap())
    }

    /// Patterns compile up to each weight limit `docs/reference/limits.md` gives, and one
    /// past it fails the compile at its own call.
    #[test]
    fn patterns_compile_to_each_weight_limit_and_no_further() {
        let compiled = |calls: &[&str]| {
            compile_vrl(&calls.join("\n"), None)
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        let call = |pattern: &str| format!(r#".x = parse_groks!(.v, ["{pattern}"])"#);
        // The most fields one pattern takes.
        let (mut most, mut past) = (1, 1 << 8);
        assert!(pattern_of(past).1 > 32 << 20);
        while past - most > 1 {
            let middle = usize::midpoint(most, past);
            if pattern_of(middle).1 > 32 << 20 {
                past = middle;
            } else {
                most = middle;
            }
        }
        assert_eq!(compiled(&[&call(&pattern_of(most).0)]), Ok(()));
        let heavy = pattern_of(past).0;
        let second = format!(r#"%{{WORD:a}}", "{heavy}"#);
        for (pattern, at) in [(&heavy, 0), (&second, 1)] {
            let error = compiled(&[".y = 1", &call(pattern)]).unwrap_err();
            let want = format!("pattern {at} compiles to more than");
            assert!(error.contains(&want), "{error}");
            assert!(error.contains(":2:"), "{error}");
        }

        let (pattern, weight) = pattern_of(most / 4);
        let call = call(&pattern);
        let fit = (128 << 20) / weight;
        assert_eq!(compiled(&vec![&*call; fit]), Ok(()));
        let error = compiled(&vec![&*call; fit + 1]).unwrap_err();
        assert!(error.contains("the program's patterns"), "{error}");
        assert!(error.contains(&format!(":{}:", fit + 1)), "{error}");
    }
}
