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

use bytes::Bytes;
use regex_automata::nfa::thompson::NFA;
use regex_automata::util::syntax::Config as Syntax;
use scalo::grippo::grok::{Dialect, Grok, GrokBuildError, Library, Span};
use scalo::grippo::parse::Fields;
use scalo::grippo::path::keys;
use vrl::compiler::Resolved;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::value::{KeyString, ObjectMap, Value};

use super::{Argument, argument, fell_back, settle};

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
/// patterns and aliases: one parser for each pattern, in the call's order.
#[derive(Debug)]
pub struct ParseGroks(Vec<Grok>);

impl ParseGroks {
    /// The parsers for a call with these arguments, or `None` to leave every
    /// line to the stdlib.
    pub fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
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
        if patterns
            .iter()
            .any(|p| p.is_empty() || !readable(p, &alias_names))
        {
            return None;
        }
        for name in &alias_names {
            if !readable(aliases.get(name)?, &alias_names) {
                return None;
            }
        }
        // A build grippo refuses, `GrokBuildError::Atomic` among them, leaves
        // the call to the stdlib.
        patterns
            .iter()
            .map(|pattern| parser(pattern, &aliases))
            .collect::<Result<_, _>>()
            .inspect_err(|e| tracing::debug!(error = %e, "parse_groks call runs on the vrl stdlib"))
            .ok()
            .map(Self)
    }

    /// What each pattern weighs, `None` where the linear engine doesn't take it.
    pub fn weights(&self) -> impl Iterator<Item = Option<usize>> {
        self.0.iter().map(weight)
    }

    /// The call's result for `value`, or `None` to leave it to the stdlib.
    pub fn parse(&self, value: &Value) -> Option<Resolved> {
        let parsed = self.first_match(value);
        if parsed.is_some() {
            settle();
        } else {
            fell_back();
        }
        parsed
    }

    fn first_match(&self, value: &Value) -> Option<Resolved> {
        let line = value.as_bytes()?;
        // The stdlib reads a line that isn't UTF-8 with each bad byte as
        // U+FFFD, which grippo's classes and `.` don't match.
        if std::str::from_utf8(line).is_err() {
            return None;
        }
        let mut fields = Fields::new();
        for grok in &self.0 {
            // A search past the backtrack budget runs the stdlib.
            if grok.parse_indexed(line, &mut fields).ok()?.is_some() {
                return nested(&fields).map(|map| Ok(Value::Object(map)));
            }
        }
        Some(Err(NO_MATCH.into()))
    }
}

/// `pattern` read as the stdlib reads it.
fn parser(pattern: &str, aliases: &Library) -> Result<Grok, GrokBuildError> {
    Grok::builder("vrl:parse_groks")
        .dialect(Dialect::Oniguruma)
        .span(Span::Whole)
        .drop_empty(true)
        .atomic_number(true)
        .ascii_classes(false)
        .wide_ipv6_zone(true)
        .pattern(pattern)
        .aliases(aliases.clone())
        .build()
}

/// About the bytes one search of `grok` needs, read off the regex grippo
/// expands its pattern to.
fn weight(grok: &Grok) -> Option<usize> {
    let explained = grok.explain();
    let regex = explained.split_once('\n')?.1;
    let regex = regex.strip_prefix("   ")?.trim_end_matches('\n');
    let nfa = NFA::compiler()
        .configure(NFA::config().utf8(false))
        .syntax(Syntax::new().utf8(false))
        .build(regex)
        .ok()?;
    Some(nfa.states().len() * nfa.group_info().slot_len() * 16)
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A change to `explain`'s format would weigh every pattern as `None`.
    #[test]
    #[expect(
        clippy::literal_string_with_formatting_args,
        reason = "grok's %{NAME:field} is not a Rust format argument"
    )]
    fn a_plain_pattern_has_a_weight() {
        let weigh = |pattern| weight(&parser(pattern, &Library::empty()).unwrap()).unwrap();
        assert!(weigh("%{WORD:a}") > 0);
        assert!(weigh("%{WORD:a} %{WORD:b}") > weigh("%{WORD:a}"));
    }
}
