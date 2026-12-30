// Project:   dfe-transform-vrl
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed test
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses `dfe_transform_vrl` and its public dependencies only, so
//! the libFuzzer bins in `fuzz/fuzz_targets` and the stable `cargo test` in
//! `tests/integration/fuzz_seeds.rs` compile the same bodies.

use std::io::Write as _;
use std::sync::LazyLock;

use dfe_transform_vrl::config::{EnrichmentSourceConfig, EnrichmentTableConfig, FileFormat};
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::runner::run_vrl;
use dfe_transform_vrl::enrichment::EnrichmentRegistry;
use dfe_transform_vrl::enrichment::loader::{ColumnSchema, load_from_source};
use dfe_transform_vrl::pipeline::{deserialize_event, serialize_event};
use vrl::compiler::Program;
use vrl::value::Value;

// The seed test and the fuzz bins use different subsets of these helpers.
#[allow(dead_code)]
#[path = "../../tests/common/grippo_compare.rs"]
pub mod grippo_compare;

/// The shipped filebeat program, compiled once per process.
fn filebeat_program() -> &'static Program {
    static PROGRAM: LazyLock<Program> = LazyLock::new(|| {
        let source = include_str!("../../pipelines/filebeat/filebeat.vrl");
        let dir = tempfile::tempdir().expect("temp dir for the timezones table");
        let path = dir.path().join("timezones.csv");
        std::fs::write(
            &path,
            include_str!("../../pipelines/filebeat/timezones.csv"),
        )
        .expect("write the timezones table");
        let registry = EnrichmentRegistry::load(&[EnrichmentTableConfig {
            name: "timezones".into(),
            path: path.to_string_lossy().into_owned(),
            key_columns: vec!["abbreviation".into()],
            ..Default::default()
        }])
        .expect("the timezones table loads")
        .into_arc();
        compile_vrl(source, Some(registry))
            .expect("filebeat.vrl compiles")
            .program
    });
    &PROGRAM
}

/// Arbitrary bytes as a JSON event, through the shipped program and back to JSON.
///
/// `run_vrl` turns a caught panic into a `VRL panicked` error, so that text
/// is asserted here.
pub fn event_roundtrip(data: &[u8]) {
    let Ok(mut value) = deserialize_event(data) else {
        return;
    };
    match run_vrl(filebeat_program(), &mut value) {
        Ok(out) => {
            let _ = std::hint::black_box(serialize_event(&out));
        }
        Err(e) => {
            let text = e.to_string();
            assert!(
                !text.contains("VRL panicked"),
                "the shipped program panicked on a record: {text}"
            );
        }
    }
}

/// The longest value the transform's `parse_csv` takes, past which it answers
/// an error where the stdlib parses.
const CSV_LIMIT: usize = 1 << 20;
/// The same for `parse_key_value`.
const KV_LIMIT: usize = 128 << 10;

/// The grippo CSV swap against the stdlib `parse_csv`, on the bytes as given.
pub fn grippo_csv(data: &[u8]) {
    if data.len() > CSV_LIMIT {
        return;
    }
    for source in [r"parse_csv(.v)", r#"parse_csv(.v, delimiter: ";")"#] {
        assert_agrees(source, data);
    }
}

/// The grippo key-value swap against the stdlib `parse_key_value`.
pub fn grippo_kv(data: &[u8]) {
    if data.len() > KV_LIMIT {
        return;
    }
    for source in [
        r"parse_key_value(.v)",
        r#"parse_key_value(.v, key_value_delimiter: "=", field_delimiter: " ", accept_standalone_key: true, whitespace: "strict")"#,
    ] {
        assert_agrees(source, data);
    }
}

/// The call wrapped as the equivalence test wraps it, so the fallible form compiles on `.v`.
fn assert_agrees(call: &str, data: &[u8]) {
    let source = format!("out, err = {call}\n[out, err]");
    let tally = grippo_compare::compare(&source, [Value::Bytes(data.to_vec().into())]);
    assert_eq!(
        tally.differ(),
        0,
        "{call} differs from the stdlib on {data:?}"
    );
}

/// Arbitrary bytes written as a CSV, JSON and YAML enrichment source in turn.
pub fn enrichment_load(data: &[u8]) {
    let key_columns = vec![String::from("id")];
    let schema = ColumnSchema::default();
    for (format, suffix) in [
        (FileFormat::Csv, ".csv"),
        (FileFormat::Json, ".json"),
        (FileFormat::Yaml, ".yaml"),
    ] {
        let mut file = tempfile::Builder::new()
            .suffix(suffix)
            .tempfile()
            .expect("temp enrichment source");
        file.write_all(data).expect("write the enrichment source");
        let source = EnrichmentSourceConfig::File {
            path: file.path().to_string_lossy().into_owned(),
            format: Some(format),
        };
        let _ = std::hint::black_box(load_from_source(&source, "fuzz", &key_columns, &schema));
    }
}
