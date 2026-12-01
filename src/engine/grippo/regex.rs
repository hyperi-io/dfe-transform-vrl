// Project:   dfe-transform-vrl
// File:      src/engine/grippo/regex.rs
// Purpose:   replace on grippo's StrMatcher
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `replace` with a regex literal, on grippo's `StrMatcher`, which gives the
//! regex crate's matches and runs a byte or literal pattern without the regex
//! engine.
//!
//! The stdlib reads a record as UTF-8 with each broken sequence as U+FFFD, so
//! this does too before it matches.

use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;
use scalo::grippo::strmatch::{ReplaceSyntax, Replacement, StrMatcher};
use vrl::compiler::expression::Expression;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Resolved};
use vrl::value::Value;

use super::{Argument, Fast, argument, takes_value};

/// `replace(value, r'...', "with")`, with an optional constant `count`.
#[derive(Clone, Debug)]
pub struct Replace {
    value: Box<dyn Expression>,
    matcher: Arc<StrMatcher>,
    with: Arc<Replacement>,
    count: i64,
}

impl Fast for Replace {
    fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        if !takes_value(state, arguments) {
            return None;
        }
        let matcher = matcher(state, arguments)?;
        let Argument::Constant(Value::Bytes(with)) = argument(state, arguments, "with") else {
            return None;
        };
        let with = Arc::new(matcher.replacement(
            String::from_utf8_lossy(&with).as_bytes(),
            ReplaceSyntax::Rust,
        ));
        let count = match argument(state, arguments, "count") {
            Argument::Absent => -1,
            Argument::Constant(Value::Integer(n)) => n,
            _ => return None,
        };
        Some(Self {
            value: arguments.required("value"),
            matcher,
            with,
            count,
        })
    }

    fn run(&self, ctx: &mut Context) -> Option<Resolved> {
        let Ok(Value::Bytes(bytes)) = self.value.resolve(ctx) else {
            return None;
        };
        let hay = match String::from_utf8_lossy(&bytes) {
            Cow::Borrowed(_) => bytes,
            Cow::Owned(lossy) => Bytes::from(lossy),
        };
        let out = match usize::try_from(self.count) {
            Ok(0) => Cow::Borrowed(&hay[..]),
            Ok(limit) => self.matcher.replacen(&hay, limit, &self.with),
            Err(_) => self.matcher.replace_all(&hay, &self.with),
        };
        Some(Ok(Value::Bytes(match out {
            Cow::Borrowed(part) => hay.slice_ref(part),
            Cow::Owned(owned) => Bytes::from(owned),
        })))
    }
}

/// The call's regex literal as a `StrMatcher`. A regex that can match the
/// empty string stays on the stdlib: `StrMatcher` searches bytes, so it
/// finds an empty match inside a multi-byte character, where the regex
/// crate's `str` search skips to the next character.
fn matcher(state: &TypeState, arguments: &ArgumentList) -> Option<Arc<StrMatcher>> {
    let Argument::Constant(Value::Regex(regex)) = argument(state, arguments, "pattern") else {
        return None;
    };
    let shortest = regex_syntax::parse(regex.as_str())
        .ok()?
        .properties()
        .minimum_len();
    if shortest.is_none_or(|len| len == 0) {
        return None;
    }
    StrMatcher::new(regex.as_str()).ok().map(Arc::new)
}
