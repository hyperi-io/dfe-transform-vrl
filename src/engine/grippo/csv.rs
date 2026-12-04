// Project:   dfe-transform-vrl
// File:      src/engine/grippo/csv.rs
// Purpose:   parse_csv on grippo's CSV first-record reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `parse_csv` on grippo's CSV reader: the first record, quotes read as
//! csv-core reads them, which the stdlib's `csv` crate is built on.

use scalo::grippo::format::csv::{Csv, CsvConfig, Quoting};
use scalo::grippo::parse::Fields;
use vrl::compiler::expression::Expression;
use vrl::compiler::function::ArgumentList;
use vrl::compiler::state::TypeState;
use vrl::compiler::{Context, Resolved};
use vrl::value::Value;

use super::{Argument, Fast, argument, takes_value};

/// One `parse_csv` call whose delimiter is a constant.
#[derive(Clone, Debug)]
pub struct ParseCsv {
    value: Box<dyn Expression>,
    csv: Csv,
}

impl Fast for ParseCsv {
    fn build(state: &TypeState, arguments: &ArgumentList) -> Option<Self> {
        if !takes_value(state, arguments) {
            return None;
        }
        let delimiter = match argument(state, arguments, "delimiter") {
            Argument::Absent => ',',
            Argument::Constant(value) => match value.as_bytes().map(|b| &b[..]) {
                Some(&[byte]) if byte.is_ascii() => char::from(byte),
                _ => return None,
            },
            Argument::Computed => return None,
        };
        let mut config = CsvConfig::default();
        config.delimiter = delimiter;
        config.quoting = Quoting::Lenient;
        let csv = Csv::new(config).ok()?;
        Some(Self {
            value: arguments.required("value"),
            csv,
        })
    }

    fn run(&self, ctx: &mut Context) -> Option<Resolved> {
        let value = self.value.resolve(ctx).ok()?;
        let bytes = value.as_bytes()?;
        let mut fields = Fields::new();
        // A lenient read has no CsvError, so the stdlib never runs from here.
        self.csv.first_record(bytes, &mut fields).ok()?;
        let record: Vec<Value> = fields
            .as_slice()
            .iter()
            .map(|(_, field)| Value::Bytes(bytes::Bytes::copy_from_slice(&field.bytes)))
            .collect();
        Some(Ok(Value::Array(record)))
    }
}
