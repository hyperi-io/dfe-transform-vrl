// Project:   dfe-transform-vrl
// File:      src/engine/bounded/redact.rs
// Purpose:   vrl's redact, with a bound on what one call builds
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! vrl's `redact` run one pattern at a time, so each result's length is known
//! before it's built.

use std::sync::Arc;

use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Expression, ExpressionError, Function, Resolved, TimeZone};
use vrl::value::Value;

use super::values::{literal, regex_literal};
use super::{Budget, Call, guards, too_large};

/// A call's filters as one VRL literal for each pattern, and its redactor.
pub(super) struct Written {
    filters: Vec<String>,
    redactor: Option<String>,
}

impl Written {
    /// `None` where vrl's compile rejects the call.
    pub(super) fn read(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        let mut filters = Vec::new();
        for filter in arguments.required_array("filters").ok()? {
            patterns(&filter.resolve_constant(state)?, &mut filters);
        }
        let redactor = match arguments.optional("redactor") {
            Some(expr) => Some(redactor(&expr.resolve_constant(state)?)?),
            None => None,
        };
        Some(Self { filters, redactor })
    }
}

/// Add a filter's patterns to `into`, each as a filter of its own.
fn patterns(filter: &Value, into: &mut Vec<String>) {
    match filter {
        Value::Regex(regex) => into.push(regex_literal(regex.as_str())),
        Value::Object(object)
            if object.get("type").and_then(Value::as_bytes).map(|t| &t[..]) == Some(b"pattern") =>
        {
            let Some(Value::Array(listed)) = object.get("patterns") else {
                return;
            };
            for pattern in listed {
                match pattern {
                    Value::Regex(regex) => into.push(regex_literal(regex.as_str())),
                    other => into.extend(other.to_str_lossy().map(|text| {
                        let text = literal(&text);
                        format!(r#"{{"type": "pattern", "patterns": [{text}]}}"#)
                    })),
                }
            }
        }
        // The one filter vrl has beside patterns.
        _ => into.push(literal("us_social_security_number")),
    }
}

fn redactor(value: &Value) -> Option<String> {
    let Value::Object(object) = value else {
        return value.to_str_lossy().map(|name| literal(&name));
    };
    let fields = ["type", "replacement", "variant", "encoding"]
        .into_iter()
        .filter_map(|key| {
            let text = object.get(key)?.to_str_lossy()?;
            Some(format!(r#""{key}": {}"#, literal(&text)))
        });
    Some(format!("{{{}}}", fields.collect::<Vec<_>>().join(", ")))
}

/// vrl's `redact` compiled for one pattern.
#[derive(Debug)]
struct Stage {
    /// With the call's redactor.
    redacted: Box<dyn Expression>,
    /// With nothing in place of a match.
    dropped: Box<dyn Expression>,
    /// With one byte in place of a match.
    marked: Box<dyn Expression>,
}

/// A call's patterns in the order vrl applies them to each string.
#[derive(Debug)]
pub(super) struct Stages {
    stages: Vec<Stage>,
    /// The bytes the call's redactor writes for one match, a hash included.
    width: usize,
}

impl Stages {
    /// `None` where `upstream` doesn't compile for a pattern.
    pub(super) fn build(upstream: &Arc<dyn Function>, written: &Written) -> Option<Self> {
        let compile = |filter: &str, redactor: Option<&str>| {
            let redactor = redactor.map(|r| format!(", redactor: {r}"));
            let redactor = redactor.unwrap_or_default();
            let source = format!("checked!(value: .value, filters: [{filter}]{redactor})");
            guards::capture(Arc::clone(upstream), &source)
        };
        let chosen = written.redactor.as_deref();
        let one = compile("r'x'", chosen)?;
        let one = guards::rerun_in(
            one.as_ref(),
            [("value", Value::from("x"))],
            TimeZone::default(),
        );
        let stages = written.filters.iter().map(|filter| {
            Some(Stage {
                redacted: compile(filter, chosen)?,
                dropped: compile(filter, Some(r#"{"type": "text", "replacement": ""}"#))?,
                marked: compile(filter, Some(r#"{"type": "text", "replacement": "."}"#))?,
            })
        });
        Some(Self {
            stages: stages.collect::<Option<_>>()?,
            width: length(&one.ok()?),
        })
    }

    /// `value` with every string in it redacted, as vrl walks it.
    fn apply(&self, value: Value, budget: &mut Budget, ctx: &mut Context) -> Resolved {
        Ok(match value {
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|item| self.apply(item, budget, ctx))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(key, item)| Ok((key, self.apply(item, budget, ctx)?)))
                    .collect::<Result<_, ExpressionError>>()?,
            ),
            other => match other.to_str_lossy() {
                Some(text) => self.text(Value::from(text.into_owned()), budget, ctx)?,
                None => other,
            },
        })
    }

    fn text(&self, mut text: Value, budget: &mut Budget, ctx: &mut Context) -> Resolved {
        let zone = *ctx.timezone();
        let run =
            |stage: &dyn Expression, text: Value| guards::rerun_in(stage, [("value", text)], zone);
        for stage in &self.stages {
            let len = length(&text);
            // At most one match starts at each byte and one at the end.
            let most = len.saturating_add(len.saturating_add(1).saturating_mul(self.width));
            if most > budget.left {
                let kept = length(&run(stage.dropped.as_ref(), text.clone())?);
                let matches = length(&run(stage.marked.as_ref(), text.clone())?) - kept;
                if matches.saturating_mul(self.width).saturating_add(kept) > budget.left {
                    return Err(too_large(budget.function, budget.scale));
                }
            }
            text = run(stage.redacted.as_ref(), text)?;
        }
        budget.spend(length(&text))?;
        Ok(text)
    }
}

fn length(text: &Value) -> usize {
    text.as_bytes().map_or(0, bytes::Bytes::len)
}

/// vrl's `redact`, the strings it gives back charged to one budget.
pub(super) fn redact(call: &Call, ctx: &mut Context) -> Resolved {
    let Some(stages) = &call.redaction else {
        return Err("redact: the function can't be run".into());
    };
    let value = call.get(ctx, "value")?;
    stages.apply(value, &mut Budget::new(call), ctx)
}
