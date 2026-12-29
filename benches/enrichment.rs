// Project:   dfe-transform-vrl
// File:      benches/enrichment.rs
// Purpose:   Enrichment table lookups per event, exact and ignoring case
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A 20,000-row CSV table looked up from VRL, one bench a lookup shape, to
//! compare a build against another. `exact` reads the key's bucket,
//! `ignoring_case` asks for the same rows in another case, and `scan` pins a
//! column that is not the key, which reads every row.

#![expect(clippy::panic, reason = "a bench stops on a broken fixture")]

use std::fmt::Write as _;
use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use dfe_transform_vrl::config::{EnrichmentSourceConfig, EnrichmentTableConfig, FileFormat};
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::runner::run_vrl;
use dfe_transform_vrl::enrichment::EnrichmentRegistry;
use vrl::compiler::Program;
use vrl::value::Value;

const ROWS: usize = 20_000;
const EVENTS: usize = 256;

/// The table, written to `dir`, and a program that runs `source` against it.
fn program(dir: &tempfile::TempDir, source: &str) -> Program {
    let mut csv = String::from("k,group,v\n");
    for i in 0..ROWS {
        let _ = writeln!(csv, "Key{i:05},g{},{i}", i % 100);
    }
    let path = dir.path().join("t.csv");
    std::fs::write(&path, csv).unwrap_or_else(|e| panic!("write table: {e}"));
    let registry = EnrichmentRegistry::load(&[EnrichmentTableConfig {
        name: "t".to_string(),
        source: Some(EnrichmentSourceConfig::File {
            path: path.to_string_lossy().into_owned(),
            format: Some(FileFormat::Csv),
        }),
        key_columns: vec!["k".to_string()],
        ..Default::default()
    }])
    .unwrap_or_else(|e| panic!("load table: {e}"))
    .into_arc();
    compile_vrl(source, Some(registry))
        .unwrap_or_else(|e| panic!("compile: {e}"))
        .program
}

/// `EVENTS` events, each naming a row's key with `key` applied to its number.
fn events(key: impl Fn(usize) -> String) -> Vec<Value> {
    (0..EVENTS)
        .map(|i| {
            let n = i * (ROWS / EVENTS);
            Value::from(serde_json::json!({ "k": key(n), "group": format!("g{}", n % 100) }))
        })
        .collect()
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

fn lookups(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
    let exact = program(
        &dir,
        r#".rows = find_enrichment_table_records!("t", {"k": .k})"#,
    );
    run_all(c, "exact", &exact, &events(|n| format!("Key{n:05}")));

    let folded = program(
        &dir,
        r#".rows = find_enrichment_table_records!("t", {"k": .k}, case_sensitive: false)"#,
    );
    run_all(
        c,
        "ignoring_case",
        &folded,
        &events(|n| format!("KEY{n:05}")),
    );

    let scan = program(
        &dir,
        r#".rows = find_enrichment_table_records!("t", {"v": "no such value"})"#,
    );
    run_all(c, "scan", &scan, &events(|n| format!("Key{n:05}"))[..8]);
}

criterion_group!(benches, lookups);
criterion_main!(benches);
