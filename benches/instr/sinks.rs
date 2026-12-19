// Project:   dfe-transform-vrl
// File:      benches/instr/sinks.rs
// Purpose:   The bundled pipeline, the event state and the steps every workload's arms share
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One poll as the pipeline takes it: each record's JSON payload read into a VRL value, the
//! program run over it and the value written back as JSON. The consume, the sink and the dead
//! letter path are outside every arm.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N times the bytes of
//! one step. The deserialise arm returns the input's length and the run arm the programs that
//! ran, so the two judge the work done. Setup checks the serialised output of the warm-up step
//! against each case's expected fields.

#![allow(
    clippy::panic,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::Bytes;
use dfe_transform_vrl::config::EnrichmentTableConfig;
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::runner::run_vrl;
use dfe_transform_vrl::enrichment::EnrichmentRegistry;
use dfe_transform_vrl::pipeline::{deserialize_event, serialize_event};
use vrl::compiler::Program;
use vrl::value::Value;

/// The bundled filebeat program and the table it reads, compiled in as the release image carries them.
const PIPELINE: &str = include_str!("../../pipelines/filebeat/filebeat.vrl");
const TIMEZONES: &str = include_str!("../../pipelines/filebeat/timezones.csv");

/// One step through an arm's work, returning the bytes and the records it made.
pub type Step = fn(&mut Poll) -> (u64, u64);

/// One arm: its name, path label, step and committed digest.
pub type ArmSpec = (&'static str, &'static str, Step, u64);

/// The arms of one workload, the control first.
pub fn arms(table: &'static [ArmSpec], n: usize, b: usize) -> Vec<Arm> {
    table
        .iter()
        .enumerate()
        .map(|(at, &(name, path, step, digest))| {
            let arm = Arm::batch(name, n, b, move || build(step, b))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// Read the fixtures, build the program, then warm one step and check what the program makes.
fn build(step: Step, b: usize) -> BatchIteration {
    let lines = records("w1/events.ndjson", b);
    select_all(&lines);
    let mut poll = Poll::new(&lines);
    step(&mut poll);
    check(&poll, &records("w1/expect.ndjson", b));
    Box::new(move |_| step(&mut poll))
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let bytes = bench_harness::fixture(relative);
    let lines: Vec<&[u8]> = bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    lines
        .iter()
        .cycle()
        .take(count)
        .map(|line| line.to_vec())
        .collect()
}

/// The sum teardown expects of `n` steps that each make `bytes`.
#[allow(
    dead_code,
    reason = "the unit tests call it, and cargo bench compiles them out"
)]
pub const fn total(bytes: u64, n: usize) -> u64 {
    bytes * n as u64
}

/// The bundled filebeat program with its timezone table, as the service compiles it.
fn program() -> Program {
    let dir = match tempfile::tempdir() {
        Ok(dir) => dir,
        Err(e) => panic!("tempdir: {e}"),
    };
    let path = dir.path().join("timezones.csv");
    if let Err(e) = std::fs::write(&path, TIMEZONES) {
        panic!("write timezones: {e}");
    }
    let registry = match EnrichmentRegistry::load(&[EnrichmentTableConfig {
        name: "timezones".into(),
        path: path.to_string_lossy().into_owned(),
        key_columns: vec!["abbreviation".into()],
        ..Default::default()
    }]) {
        Ok(registry) => registry.into_arc(),
        Err(e) => panic!("load timezones: {e}"),
    };
    match compile_vrl(PIPELINE, Some(registry)) {
        Ok(compiled) => compiled.program,
        Err(e) => panic!("compile filebeat.vrl: {e}"),
    }
}

/// A poll's payloads and the compiled program, built outside the count.
pub struct Poll {
    payloads: Vec<Bytes>,
    program: Program,
    out: Vec<Bytes>,
}

impl Poll {
    /// The payloads of `lines`, and the program that runs over them.
    pub fn new(lines: &[Vec<u8>]) -> Self {
        Self {
            payloads: lines.iter().cloned().map(Bytes::from).collect(),
            program: program(),
            out: Vec::with_capacity(lines.len()),
        }
    }

    /// Each payload read, run and written back, in order.
    fn transformed(&self) -> Vec<Vec<u8>> {
        self.payloads
            .iter()
            .map(|payload| {
                let mut value = read(payload);
                if let Err(e) = run_vrl(&self.program, &mut value) {
                    panic!("run: {e}");
                }
                write(&value)
            })
            .collect()
    }
}

fn read(payload: &[u8]) -> Value {
    match deserialize_event(payload) {
        Ok(value) => value,
        Err(e) => panic!("deserialize: {e}"),
    }
}

fn write(value: &Value) -> Vec<u8> {
    match serialize_event(value) {
        Ok(bytes) => bytes,
        Err(e) => panic!("serialize: {e}"),
    }
}

/// The copy each arm opens with, which no pipeline change touches.
pub fn copy_step(poll: &mut Poll) -> (u64, u64) {
    poll.out.clear();
    for payload in &poll.payloads {
        poll.out.push(Bytes::copy_from_slice(payload));
    }
    let bytes = poll.out.iter().map(|payload| payload.len() as u64).sum();
    (bytes, poll.out.len() as u64)
}

/// The payloads read into VRL values.
pub fn deserialize_step(poll: &mut Poll) -> (u64, u64) {
    let mut bytes = 0;
    for payload in &poll.payloads {
        bytes += payload.len() as u64;
        std::hint::black_box(read(payload));
    }
    (bytes, poll.payloads.len() as u64)
}

/// The program run over each value, `ran` of them without an error.
pub fn run_step(poll: &mut Poll) -> (u64, u64) {
    let mut ran = 0;
    for payload in &poll.payloads {
        let mut value = read(payload);
        if run_vrl(&poll.program, &mut value).is_ok() {
            ran += 1;
        }
        std::hint::black_box(value);
    }
    (ran, ran)
}

/// Each run value written back as JSON.
pub fn serialize_step(poll: &mut Poll) -> (u64, u64) {
    let mut bytes = 0;
    let mut records = 0;
    for payload in &poll.payloads {
        let mut value = read(payload);
        if run_vrl(&poll.program, &mut value).is_ok() {
            bytes += write(&value).len() as u64;
            records += 1;
        }
    }
    (bytes, records)
}

/// The length of each payload the program makes of `lines`, in order.
#[allow(
    dead_code,
    reason = "the unit test calls it, and cargo bench compiles it out"
)]
pub fn output_lengths(lines: &[Vec<u8>]) -> Vec<usize> {
    Poll::new(lines)
        .transformed()
        .iter()
        .map(Vec::len)
        .collect()
}

/// Whether every leaf `expected` names is present and equal in `ours`. The root `tags` array
/// compares as a set, because the pipeline seeds its tags in a fixed but arbitrary order.
fn covers(path: &str, expected: &serde_json::Value, ours: &serde_json::Value) -> bool {
    use serde_json::Value as Json;
    match expected {
        Json::Object(map) => map.iter().all(|(key, want)| {
            ours.get(key).is_some_and(|have| {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                covers(&child, want, have)
            })
        }),
        Json::Array(items) if path == "tags" => ours
            .as_array()
            .is_some_and(|have| items.iter().all(|item| have.contains(item))),
        Json::Array(items) => ours.as_array().is_some_and(|have| {
            have.len() == items.len()
                && items
                    .iter()
                    .zip(have)
                    .enumerate()
                    .all(|(at, (want, have))| covers(&format!("{path}[{at}]"), want, have))
        }),
        leaf => ours == leaf,
    }
}

/// Check each payload's output against the fields its case expects.
///
/// # Panics
///
/// When an output lacks a field its case names, so the run never counts a wrong result.
pub fn check(poll: &Poll, expect: &[Vec<u8>]) {
    for (at, (output, want)) in poll.transformed().iter().zip(expect).enumerate() {
        let ours: serde_json::Value = match serde_json::from_slice(output) {
            Ok(value) => value,
            Err(e) => panic!("case {at}: the output is not JSON: {e}"),
        };
        let want: serde_json::Value = match serde_json::from_slice(want) {
            Ok(value) => value,
            Err(e) => panic!("case {at}: the expected fields are not JSON: {e}"),
        };
        assert!(
            covers("", &want, &ours),
            "case {at}: the output lacks the expected fields: {ours}"
        );
    }
}
