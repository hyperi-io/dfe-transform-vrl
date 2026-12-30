// Project:   dfe-transform-vrl
// File:      src/engine/bounded/values.rs
// Purpose:   Limits on what one parse reads
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A parser builds a value or more from each few bytes of its text, so a call
//! takes its text up to a set length. `parse_json` takes a whole record, so its
//! values are counted instead, from the marks outside JSON's strings.

use vrl::compiler::expression::{Expr, Target};
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Expression, ExpressionError, Resolved};
use vrl::value::Value;

use super::{Call, Scale, guards, too_many_objects};

/// The longest text a parse takes, in bytes.
#[derive(Clone, Copy)]
pub(super) enum Length {
    /// For memory, so `vrl.limit_scale` multiplies it.
    Memory(usize),
    /// For time, so it stays.
    Time(usize),
}

impl Length {
    pub(super) const fn at(self, scale: Scale) -> usize {
        match self {
            Self::Memory(most) => scale.of(most),
            Self::Time(most) => most,
        }
    }
}

/// The longest text one parse takes, where no shorter limit applies.
const MAX_TEXT: Length = Length::Memory(1 << 20);
/// The longest text `parse_cbor` and a hash literal take, which can build an
/// object from every few bytes.
pub(super) const MAX_TREE_TEXT: Length = Length::Memory(256 << 10);
/// The longest text `parse_yaml` takes, which can too. It bounds the scan as well.
const MAX_YAML_TEXT: Length = Length::Time(256 << 10);
/// The longest text `parse_key_value`, `parse_logfmt` and grok's `keyvalue`
/// filter take, whose time grows with the square of the keys.
pub(super) const MAX_PAIR_TEXT: Length = Length::Time(128 << 10);
/// The longest text `parse_regex_all` takes, which builds an object from each
/// match, and `parse_grok`, which can search again from every byte.
const MAX_MATCH_TEXT: Length = Length::Time(64 << 10);

/// The longest value each of these functions takes.
pub(super) const LIMITS: [(&str, Length); 22] = [
    ("chunks", MAX_TEXT),
    ("decode_mime_q", MAX_TEXT),
    ("parse_aws_cloudwatch_log_subscription_message", MAX_TEXT),
    ("parse_cbor", MAX_TREE_TEXT),
    ("parse_cef", MAX_TEXT),
    ("parse_csv", MAX_TEXT),
    ("parse_grok", MAX_MATCH_TEXT),
    ("parse_groks", MAX_TEXT),
    ("parse_influxdb", MAX_TEXT),
    ("parse_key_value", MAX_PAIR_TEXT),
    ("parse_linux_authorization", MAX_TEXT),
    ("parse_logfmt", MAX_PAIR_TEXT),
    ("parse_query_string", MAX_TEXT),
    ("parse_regex_all", MAX_MATCH_TEXT),
    ("parse_ruby_hash", MAX_TREE_TEXT),
    ("parse_syslog", MAX_TEXT),
    ("parse_tokens", MAX_TEXT),
    ("parse_url", MAX_TEXT),
    ("parse_xml", MAX_TEXT),
    ("parse_yaml", MAX_YAML_TEXT),
    ("split", MAX_TEXT),
    ("split_path", MAX_TEXT),
];

pub(super) fn limit(function: &str, scale: Scale) -> Option<usize> {
    let found = LIMITS.iter().find(|(name, _)| *name == function);
    found.map(|(_, most)| most.at(scale))
}

/// Fail a `value` longer than `most` bytes, before anything parses it.
pub(super) fn within(value: &Value, most: usize, function: &str) -> Result<(), ExpressionError> {
    let length = value.as_bytes().map_or(0, bytes::Bytes::len);
    length_fits(length, most, function)
}

/// Fail text of `length` bytes where that's more than `most`.
pub(super) fn length_fits(
    length: usize,
    most: usize,
    function: &str,
) -> Result<(), ExpressionError> {
    if length > most {
        return Err(format!("{function}: the value is longer than {most} bytes").into());
    }
    Ok(())
}

/// The most values one JSON document holds at a scale of 1, where an object counts
/// as [`OBJECT`].
pub(super) const MAX_VALUES: usize = 750_000;
/// What an object weighs against a plain value.
pub(super) const OBJECT: usize = 8;

/// What a mark outside JSON's strings adds to a document's values.
const fn weight(mark: u8) -> usize {
    match mark {
        b'{' => OBJECT,
        b'[' => 2,
        b',' | b':' => 1,
        _ => 0,
    }
}

/// The values a JSON document holds, read from the marks outside its strings.
pub fn json_units(text: &[u8]) -> usize {
    // Too short to pass the limit at twice `OBJECT` a byte.
    if text.len() <= MAX_VALUES / (2 * OBJECT) {
        return 0;
    }
    let (mut units, mut in_string) = (1, false);
    let mut bytes = text.iter();
    while let Some(&b) = bytes.next() {
        match b {
            b'\\' if in_string => _ = bytes.next(),
            b'"' => in_string = !in_string,
            _ if in_string => {}
            mark => units += weight(mark),
        }
    }
    units
}

/// The most values the parts of `text` hold as JSON documents. A mark inside a
/// string counts too, since a part can leave a string open.
pub(super) fn mark_units(text: &str) -> usize {
    text.bytes().map(weight).sum()
}

/// Fail a call whose JSON counts past the limit.
pub(super) fn fits(units: usize, function: &str, scale: Scale) -> Result<(), ExpressionError> {
    let most = scale.values();
    if units > most {
        let over = format!("{function}: the result counts past the limit of {most} values");
        return Err(over.into());
    }
    Ok(())
}

/// The value `expr` names, `None` where it computes one or names nothing.
fn named<'a>(expr: &Expr, ctx: &'a Context) -> Option<&'a Value> {
    match expr {
        Expr::Variable(variable) => ctx.state().variable(variable.ident()),
        Expr::Query(query) => match query.target() {
            Target::Internal(variable) => {
                let value = ctx.state().variable(variable.ident())?;
                value.get(query.path())
            }
            _ => ctx.target().target_get(query.external_path()?).ok()?,
        },
        _ => None,
    }
}

/// Run vrl's function for a call whose arguments gave `values`.
pub(super) fn run(
    call: &Call,
    values: impl IntoIterator<Item = (&'static str, Value)>,
    ctx: &mut Context,
) -> Resolved {
    match &call.once {
        None => call.upstream.resolve(ctx),
        Some(once) => guards::rerun(once.as_ref(), values, ctx),
    }
}

/// vrl's function, unless `settle` gives the call's result from its first
/// argument. A call whose arguments resolve twice alike reads that argument
/// where it is.
pub(super) fn unless(
    call: &Call,
    ctx: &mut Context,
    settle: impl FnOnce(&Value) -> Option<Resolved>,
) -> Resolved {
    if call.once.is_some() {
        let values = call
            .values
            .iter()
            .map(|(keyword, expr)| Ok((*keyword, expr.resolve(ctx)?)))
            .collect::<Result<Vec<_>, ExpressionError>>()?;
        if let Some(settled) = values.first().and_then(|(_, value)| settle(value)) {
            return settled;
        }
        return run(call, values, ctx);
    }
    let settled = match call.values.first() {
        Some((_, literal @ Expr::Literal(_))) => settle(&literal.resolve(ctx)?),
        Some((_, expr)) => named(expr, ctx).and_then(settle),
        None => None,
    };
    settled.unwrap_or_else(|| call.upstream.resolve(ctx))
}

/// vrl's function, on a value within the call's limit.
pub(super) fn limited(call: &Call, ctx: &mut Context) -> Resolved {
    unless(call, ctx, |value| {
        within(value, call.limit, call.name).err().map(Err)
    })
}

/// `parse_json`, on a document within the limit on values.
pub(super) fn json(call: &Call, ctx: &mut Context) -> Resolved {
    // With `max_depth` vrl holds the document in two trees.
    let twice = call.values.iter().any(|(k, _)| *k == "max_depth");
    unless(call, ctx, |value| {
        let units = json_units(value.as_bytes()?) * if twice { 2 } else { 1 };
        fits(units, call.name, call.scale).err().map(Err)
    })
}

/// vrl's function, on a value it makes no more than the limit of objects from.
fn objects(call: &Call, ctx: &mut Context, made: fn(&Value) -> usize) -> Resolved {
    unless(call, ctx, |value| {
        let over = || Err(too_many_objects(call.name, call.scale));
        (made(value) > call.scale.objects()).then(over)
    })
}

pub(super) fn to_entries(call: &Call, ctx: &mut Context) -> Resolved {
    objects(call, ctx, |value| match value {
        Value::Object(map) => map.len(),
        Value::Array(items) => items.len(),
        _ => 0,
    })
}

pub(super) fn tag_types(call: &Call, ctx: &mut Context) -> Resolved {
    objects(call, ctx, tagged)
}

/// The values in `value` that `tag_types_externally` puts in an object each.
fn tagged(value: &Value) -> usize {
    match value {
        Value::Object(map) => map.values().map(tagged).sum(),
        Value::Array(items) => items.iter().map(tagged).sum(),
        Value::Null => 0,
        _ => 1,
    }
}

/// `text` as a vrl string literal.
pub(super) fn literal(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\\' | '"' | '{' | '}' => out.extend(['\\', c]),
            _ => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(super) fn regex_literal(pattern: &str) -> String {
    // The parser unescapes `\'` in a regex literal.
    format!("r'{}'", pattern.replace('\'', "\\'"))
}

/// The program that reads each argument of a call from the target, for a call
/// whose arguments can't resolve twice. An argument vrl or grippo fixes when it
/// compiles is written out.
pub(super) fn source(
    state: &TypeState,
    arguments: &ArgumentList,
    keywords: impl Iterator<Item = &'static str>,
) -> String {
    let given = keywords.map(|keyword| {
        let constant = match keyword {
            "accept_standalone_key"
            | "count"
            | "delimiter"
            | "field_delimiter"
            | "key_value_delimiter"
            | "pattern"
            | "whitespace"
            | "with" => arguments
                .optional(keyword)
                .and_then(|expr| expr.resolve_constant(state)),
            _ => None,
        };
        match constant {
            Some(Value::Regex(regex)) => {
                format!("{keyword}: {}", regex_literal(regex.as_str()))
            }
            Some(Value::Integer(n)) => format!("{keyword}: {n}"),
            Some(Value::Boolean(on)) => format!("{keyword}: {on}"),
            constant => constant.as_ref().and_then(Value::to_str_lossy).map_or_else(
                || format!("{keyword}: .{keyword}"),
                |text| format!("{keyword}: {}", literal(&text)),
            ),
        }
    });
    format!("checked!({})", given.collect::<Vec<_>>().join(", "))
}
