// Project:   dfe-transform-vrl
// File:      src/engine/grippo/time.rs
// Purpose:   parse_timestamp on grippo's strptime reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `parse_timestamp` read by grippo's chrono-dialect strptime in the UTC zone.
//! A text it can't read, a format it can't build, any other zone and an offset
//! vrl's zone split reads another way go to vrl's own conversion, so a failure
//! carries chrono's error text.

use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use scalo::grippo::time::{StrptimeDialect, TimeDefaults, TimeFormat, parse};
use vrl::compiler::conversion::Conversion;
use vrl::compiler::expression::Expression;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::value::VrlValueConvert;
use vrl::compiler::{Context, Resolved, TimeZone};
use vrl::value::Value;

use super::{Fast, fell_back};

/// One `parse_timestamp` call. Every argument resolves once, as the stdlib
/// resolves them.
#[derive(Clone, Debug)]
pub struct ParseTimestamp {
    value: Box<dyn Expression>,
    format: Box<dyn Expression>,
    timezone: Option<Box<dyn Expression>>,
    /// The first format this call read, as grippo builds it. A call's format is
    /// nearly always one text, even where the program builds it.
    read: OnceLock<Option<(String, TimeFormat)>>,
}

impl Fast for ParseTimestamp {
    fn build(_state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        Some(Self {
            value: arguments.required("value"),
            format: arguments.required("format"),
            timezone: arguments.optional("timezone"),
            read: OnceLock::new(),
        })
    }

    fn run(&self, ctx: &mut Context) -> Option<Resolved> {
        Some(self.resolve(ctx))
    }
}

impl ParseTimestamp {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        let value = self.value.resolve(ctx)?;
        let format = self.format.resolve(ctx)?;
        let timezone = self
            .timezone
            .as_ref()
            .map(|tz| tz.resolve(ctx))
            .transpose()?;
        // vrl holds a string as `Bytes` or `String`, and `as_bytes` reads both.
        match value.as_bytes().cloned() {
            Some(text) => {
                let format = format.try_bytes_utf8_lossy()?;
                let timezone = match timezone {
                    Some(tz) => {
                        let name = tz.try_bytes()?;
                        let name = String::from_utf8_lossy(&name);
                        TimeZone::parse(&name)
                            .ok_or_else(|| format!("unable to parse timezone: {name}"))?
                    }
                    None => *ctx.timezone(),
                };
                if let Some(instant) = self.read(&text, &format, timezone) {
                    return Ok(Value::Timestamp(instant));
                }
                fell_back();
                Conversion::timestamp(&format, timezone)
                    .convert(text)
                    .map_err(|e| e.to_string().into())
            }
            None if matches!(value, Value::Timestamp(_)) => Ok(value),
            None => {
                Err(format!("unable to convert {} value to timestamp", value.kind_str()).into())
            }
        }
    }

    /// `text` read by grippo, or `None` to leave it to chrono.
    fn read(&self, text: &[u8], format: &str, timezone: TimeZone) -> Option<DateTime<Utc>> {
        if timezone != TimeZone::Named(chrono_tz::Tz::UTC) {
            return None;
        }
        let (_, read) = self
            .read
            .get_or_init(|| {
                TimeFormat::strptime(StrptimeDialect::Chrono, format)
                    .ok()
                    .map(|f| (format.to_owned(), f))
            })
            .as_ref()
            .filter(|(first, _)| first == format)?;
        let stamp = parse(read, text, &TimeDefaults::default()).ok()?;
        // vrl reads a zone format at the text's offset and any other in the zone.
        if stamp.offset.is_some() != format_has_zone(format) {
            return None;
        }
        let nanos = stamp.timestamp.as_nanosecond();
        let seconds = i64::try_from(nanos.div_euclid(1_000_000_000)).ok()?;
        let subsec = u32::try_from(nanos.rem_euclid(1_000_000_000)).ok()?;
        DateTime::from_timestamp(seconds, subsec)
    }
}

/// vrl's own test for a zone format: `%Z` counts though it sets no offset,
/// and `%::z` and `%:::z` don't though they do.
fn format_has_zone(format: &str) -> bool {
    ["%Z", "%z", "%:z", "%#z", "%+"]
        .iter()
        .any(|zone| format.contains(zone))
}
