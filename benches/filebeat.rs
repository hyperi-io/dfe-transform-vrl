// Project:   dfe-transform-vrl
// File:      benches/filebeat.rs
// Purpose:   The bundled filebeat pipeline over every case line, for two builds
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The bundled filebeat pipeline over every line in
//! `tests/fixtures/filebeat/cases.yaml`, one bench a module, to compare a
//! build against another by instructions. `control` runs a program with no
//! swapped function, and reads the same in both builds when the method holds.
//!
//! Everything it reads is compiled in, so the binary runs on a host with no
//! checkout.

#![expect(clippy::panic, reason = "a bench stops on a broken fixture")]

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use dfe_transform_vrl::config::EnrichmentTableConfig;
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::runner::run_vrl;
use dfe_transform_vrl::enrichment::EnrichmentRegistry;
use serde::Deserialize;
use vrl::compiler::Program;
use vrl::value::Value;

const PIPELINE: &str = include_str!("../pipelines/filebeat/filebeat.vrl");
const TIMEZONES: &str = include_str!("../pipelines/filebeat/timezones.csv");
const CASES: &str = include_str!("../tests/fixtures/filebeat/cases.yaml");

/// The parts of a case the bench reads.
#[derive(Deserialize)]
struct Case {
    module: String,
    line: String,
    #[serde(default)]
    conf: Option<serde_json::Value>,
}

/// A program with no swapped function in it.
const CONTROL: &str = r#"
.message = upcase(string!(.message))
.size = length(.message)
.tags = push(array!(.tags), "seen")
"#;

fn event(case: &Case) -> Value {
    let mut obj = serde_json::json!({
        "message": case.line,
        "tags": [],
        "timestamp": "2026-01-01T00:00:00Z",
    });
    if let Some(conf) = &case.conf {
        obj["_conf"] = conf.clone();
    }
    Value::from(obj)
}

fn pipeline() -> Program {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
    let path = dir.path().join("timezones.csv");
    std::fs::write(&path, TIMEZONES).unwrap_or_else(|e| panic!("write timezones: {e}"));
    let registry = EnrichmentRegistry::load(&[EnrichmentTableConfig {
        name: "timezones".into(),
        path: path.to_string_lossy().into_owned(),
        key_columns: vec!["abbreviation".into()],
        ..Default::default()
    }])
    .unwrap_or_else(|e| panic!("load timezones: {e}"))
    .into_arc();
    compile_vrl(PIPELINE, Some(registry))
        .unwrap_or_else(|e| panic!("compile filebeat.vrl: {e}"))
        .program
}

fn run_all(c: &mut Criterion, name: &str, program: &Program, events: &[Value]) {
    // A program that fails would otherwise be timed as if it ran.
    for event in events {
        run_vrl(program, &mut event.clone()).unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    c.bench_function(name, |b| {
        b.iter(|| {
            for event in events {
                let mut event = event.clone();
                let _ = black_box(run_vrl(program, &mut event));
            }
        });
    });
}

fn filebeat(c: &mut Criterion) {
    let cases: Vec<Case> = scalo::yaml::from_str(CASES, "cases.yaml", scalo::yaml::Profile::Data)
        .unwrap_or_else(|e| panic!("parse cases.yaml: {e}"));
    let control = compile_vrl(CONTROL, None)
        .unwrap_or_else(|e| panic!("compile control: {e}"))
        .program;
    let all: Vec<Value> = cases.iter().map(event).collect();
    run_all(c, "control", &control, &all);
    let program = pipeline();
    for module in ["meraki", "ios", "umbrella"] {
        let events: Vec<Value> = cases
            .iter()
            .filter(|case| case.module == module)
            .map(event)
            .collect();
        run_all(c, module, &program, &events);
    }
}

criterion_group!(benches, filebeat);
criterion_main!(benches);
