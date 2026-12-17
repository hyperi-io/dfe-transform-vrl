// Project:   dfe-transform-vrl
// File:      src/engine/grippo/grok.rs
// Purpose:   parse_groks on grippo's linear-time grok
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `parse_groks` on grippo's grok, which matches in linear time where the
//! stdlib's Oniguruma backtracks.
//!
//! The stdlib wraps each pattern in `\A...\z`, reads it as Oniguruma does,
//! tries the patterns in order and drops empty captures, which is grippo's
//! `Span::Whole`, `Dialect::Oniguruma` and `drop_empty`. `NUMBER` is atomic,
//! `\w`, `\d` and `\s` read Unicode, and an `IPV6` zone runs to the end of
//! the line, as the stdlib's library has them. A call this path can't read
//! exactly runs the stdlib: a matcher or filter from Datadog's grammar, a
//! line that isn't UTF-8, a capture two groups write, or a search past
//! grippo's backtrack budget.

use std::sync::Arc;

use bytes::Bytes;
use scalo::grippo::grok::{Dialect, Grok, Library, Span};
use scalo::grippo::parse::Fields;
use scalo::grippo::path::keys;
use vrl::compiler::expression::Expression;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Resolved};
use vrl::value::{KeyString, ObjectMap, Value};

use super::{Argument, Fast, argument, takes_value};

/// The error the stdlib gives a value no pattern matches.
const NO_MATCH: &str = "unable to parse grok: value does not match any rule";

/// The library names `tests/integration/grippo_equivalence.rs` holds to the
/// stdlib's definitions. A pattern naming any other runs on the stdlib.
const TESTED_NAMES: &[&str] = &[
    "CISCOTIMESTAMP",
    "DATA",
    "GREEDYDATA",
    "HOSTNAME",
    "INT",
    "IP",
    "IPV4",
    "IPV6",
    "MAC",
    "NONNEGINT",
    "NOTSPACE",
    "NUMBER",
    "POSINT",
    "QS",
    "SPACE",
    "SYSLOGTIMESTAMP",
    "WORD",
];

/// `parse_groks(value, patterns: [...], aliases: {...})` with constant
/// patterns and aliases.
#[derive(Clone, Debug)]
pub struct ParseGroks {
    value: Box<dyn Expression>,
    grok: Arc<Grok>,
}

impl Fast for ParseGroks {
    fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        if !takes_value(state, arguments) {
            return None;
        }
        if !matches!(
            argument(state, arguments, "alias_sources"),
            Argument::Absent
        ) {
            return None;
        }
        let Argument::Constant(Value::Array(list)) = argument(state, arguments, "patterns") else {
            return None;
        };
        let patterns = list
            .iter()
            .map(|p| String::from_utf8(p.as_bytes()?.to_vec()).ok())
            .collect::<Option<Vec<String>>>()?;
        let mut aliases = Library::empty();
        let mut alias_names = Vec::new();
        match argument(state, arguments, "aliases") {
            Argument::Absent => {}
            Argument::Constant(Value::Object(map)) => {
                for (name, definition) in map {
                    let definition = String::from_utf8(definition.as_bytes()?.to_vec()).ok()?;
                    alias_names.push(name.to_string());
                    aliases.add(name.to_string(), definition);
                }
            }
            Argument::Computed | Argument::Constant(_) => return None,
        }
        let mut builder = Grok::builder("vrl:parse_groks")
            .dialect(Dialect::Oniguruma)
            .span(Span::Whole)
            .drop_empty(true)
            .atomic_number(true)
            .ascii_classes(false)
            .wide_ipv6_zone(true);
        for pattern in &patterns {
            if pattern.is_empty() || !readable(pattern, &alias_names) {
                return None;
            }
            builder = builder.pattern(pattern.as_str());
        }
        for name in &alias_names {
            if !readable(aliases.get(name)?, &alias_names) {
                return None;
            }
        }
        // A build grippo refuses, `GrokBuildError::Atomic` among them, leaves
        // the call to the stdlib.
        let grok: Grok = builder
            .aliases(aliases)
            .build()
            .inspect_err(|e| tracing::debug!(error = %e, "parse_groks call runs on the vrl stdlib"))
            .ok()?;
        Some(Self {
            value: arguments.required("value"),
            grok: Arc::new(grok),
        })
    }

    fn run(&self, ctx: &mut Context) -> Option<Resolved> {
        let value = self.value.resolve(ctx).ok()?;
        let line = value.as_bytes()?;
        // The stdlib reads a line that isn't UTF-8 with each bad byte as
        // U+FFFD, which grippo's classes and `.` don't match.
        if std::str::from_utf8(line).is_err() {
            return None;
        }
        let mut fields = Fields::new();
        // A search past the backtrack budget runs the stdlib.
        match self.grok.parse_indexed(line, &mut fields).ok()? {
            None => Some(Err(NO_MATCH.into())),
            Some(_) => nested(&fields).map(|map| Ok(Value::Object(map))),
        }
    }
}

/// The captures as the stdlib nests them, each name a path of keys. `None`
/// where two captures reach one path, or one path runs through another's
/// value: the stdlib orders those by its own group numbering.
fn nested(fields: &Fields<'_>) -> Option<ObjectMap> {
    let mut root = ObjectMap::new();
    for (name, field) in fields.iter() {
        let mut path: Vec<KeyString> = keys(name).map(|k| KeyString::from(k.as_ref())).collect();
        let last = path.pop()?;
        let mut map = &mut root;
        for key in path {
            map = match map
                .entry(key)
                .or_insert_with(|| Value::Object(ObjectMap::new()))
            {
                Value::Object(inner) => inner,
                _ => return None,
            };
        }
        if map.contains_key(&last) {
            return None;
        }
        map.insert(last, Value::Bytes(Bytes::copy_from_slice(&field.bytes)));
    }
    Some(root)
}

/// Every `%{...}` in `text` is `%{NAME}` or `%{NAME:path}`, with `NAME` an
/// alias or one of [`TESTED_NAMES`], and `path` dotted plain keys. The
/// stdlib reads Datadog's lowercase matchers and filters, which grippo's
/// library doesn't hold, and the stdlib's `(?s)` is its own rewrite to
/// Oniguruma's `(?m)`.
fn readable(text: &str, aliases: &[String]) -> bool {
    if text.contains("(?s") || text.contains("(?-s") {
        return false;
    }
    let mut rest = text;
    while let Some(at) = rest.find("%{") {
        let after = &rest[at + 2..];
        let Some(end) = after.find('}') else {
            return false;
        };
        let mut parts = after[..end].split(':');
        let name = parts.next().unwrap_or_default();
        let path = parts.next();
        if parts.next().is_some() {
            return false;
        }
        if !(TESTED_NAMES.contains(&name) || aliases.iter().any(|a| a == name)) {
            return false;
        }
        if path.is_some_and(|p| !plain_path(p)) {
            return false;
        }
        rest = &after[end + 1..];
    }
    true
}

/// `a.b_c.d`: keys of ASCII letters, digits and `_`, joined by `.`.
fn plain_path(path: &str) -> bool {
    path.split('.')
        .all(|key| !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}
