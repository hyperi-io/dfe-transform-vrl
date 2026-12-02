// Project:   dfe-transform-vrl
// File:      src/engine/grippo/kv.rs
// Purpose:   parse_key_value on grippo's kv line reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `parse_key_value` on grippo's kv reader, read a line at a time.
//!
//! A line that doesn't read whole as pairs runs the stdlib's parser, which
//! writes the error it always has.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use scalo::grippo::format::kv::{Kv, KvConfig, KvReading, KvWhitespace};
use scalo::grippo::parse::{Fields, Hint, Parser};
use vrl::compiler::expression::Expression;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Resolved};
use vrl::value::{KeyString, Value};

use super::{Argument, Fast, argument, resolves_again_alike};

/// One `parse_key_value` call whose delimiters and settings are constants.
#[derive(Clone, Debug)]
pub struct ParseKv {
    value: Box<dyn Expression>,
    kv: Kv,
}

impl Fast for ParseKv {
    fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        if !resolves_again_alike(&arguments.required_expr("value")) {
            return None;
        }
        let text = |keyword, default: &str| match argument(state, arguments, keyword) {
            Argument::Absent => Some(default.to_owned()),
            Argument::Constant(Value::Bytes(bytes)) => String::from_utf8(bytes.to_vec()).ok(),
            _ => None,
        };
        let separator = text("key_value_delimiter", "=")?;
        let pair = text("field_delimiter", " ")?;
        let whitespace = match text("whitespace", "lenient")?.as_str() {
            "lenient" => KvWhitespace::Lenient,
            "strict" => KvWhitespace::Strict,
            _ => return None,
        };
        let standalone = match argument(state, arguments, "accept_standalone_key") {
            Argument::Absent => true,
            Argument::Constant(Value::Boolean(on)) => on,
            _ => return None,
        };
        let mut config = KvConfig::default();
        config.pair = Some(pair);
        config.separator = separator;
        "'".clone_into(&mut config.extra_quotes);
        config.standalone = standalone;
        config.reading = KvReading::Line;
        config.whitespace = whitespace;
        let kv = Kv::new(&config).ok()?;
        Some(Self {
            value: arguments.required("value"),
            kv,
        })
    }

    fn run(&self, ctx: &mut Context) -> Option<Resolved> {
        let Ok(Value::Bytes(bytes)) = self.value.resolve(ctx) else {
            return None;
        };
        let mut fields = Fields::new();
        self.kv.parse(&bytes, &mut fields).ok()?;
        Some(Ok(Value::Object(grouped(&fields))))
    }
}

/// The pairs as the stdlib groups them: a key given twice is a list of its
/// values in line order, and a key with no value is `true` only where the
/// line gives it none.
fn grouped(fields: &Fields<'_>) -> BTreeMap<KeyString, Value> {
    let mut map: BTreeMap<KeyString, Value> = BTreeMap::new();
    for (name, field) in fields.as_slice() {
        let value = match field.hint {
            Hint::Bool => Value::Boolean(true),
            _ => Value::Bytes(bytes::Bytes::copy_from_slice(&field.bytes)),
        };
        match map.entry(key(name)) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(mut entry) if value != Value::Boolean(true) => {
                let existing = entry.get_mut();
                match existing {
                    Value::Boolean(true) => *existing = value,
                    Value::Array(values) => values.push(value),
                    _ => {
                        let first = std::mem::replace(existing, Value::Null);
                        *existing = Value::Array(vec![first, value]);
                    }
                }
            }
            Entry::Occupied(_) => {}
        }
    }
    map
}

/// The key as the line wrote it. grippo writes a key holding `.`, `[`, `]` or
/// `"` as a JSON string in brackets.
fn key(name: &str) -> KeyString {
    name.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .and_then(|quoted| serde_json::from_str::<String>(quoted).ok())
        .map_or_else(|| KeyString::from(name), KeyString::from)
}
