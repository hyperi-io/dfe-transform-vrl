// Project:   dfe-transform-vrl
// File:      tests/common/grippo_compare.rs
// Purpose:   Compare each grippo swap with the vrl stdlib function it replaces
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Shared by the grippo equivalence tests and the fuzz bodies, so both judge
//! a program by the same reference and the same outcome.

use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::grippo;
use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::compiler::{CompileConfig, Program, compile_with_external, state};
use vrl::value::{ObjectMap, Value};

/// `source` compiled on the stdlib alone, the reference.
pub fn stdlib(source: &str) -> Program {
    compile_with_external(
        source,
        &vrl::stdlib::all(),
        &state::ExternalEnv::default(),
        CompileConfig::default(),
    )
    .unwrap_or_else(|e| panic!("stdlib compile of {source}: {e:?}"))
    .program
}

/// `source` compiled as the transform compiles it, with the grippo swaps.
pub fn swapped(source: &str) -> Program {
    compile_vrl(source, None)
        .unwrap_or_else(|e| panic!("compile of {source}: {e}"))
        .program
}

/// A record holding `v`.
pub fn record(v: Value) -> Value {
    Value::Object(ObjectMap::from([("v".into(), v)]))
}

/// What a program gives for a record, its error text included.
pub fn outcome(program: &Program, v: &Value) -> Result<Value, String> {
    run_vrl(program, &mut record(v.clone())).map_err(|e| e.to_string())
}

/// What a program gives for a record, and the record it leaves.
fn run(program: &Program, v: &Value) -> (Result<Value, String>, Value) {
    let mut record = record(v.clone());
    let given = run_vrl(program, &mut record).map_err(|e| e.to_string());
    (given, record)
}

/// What `source` gives for `v`, where the stdlib gives the same and leaves the
/// same record. `Err` is the start of what each gave.
pub fn as_stdlib(source: &str, v: &Value) -> Result<Result<Value, String>, String> {
    let (want, got) = (run(&stdlib(source), v), run(&swapped(source), v));
    if want == got {
        return Ok(got.0);
    }
    let start = |given| format!("{given:?}").chars().take(200).collect::<String>();
    Err(format!("stdlib {}, ours {}", start(want), start(got)))
}

/// Whether `value` is an object or an array holding nothing, which is what grok
/// gives for a filter that failed.
pub fn is_empty(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.is_empty(),
        Value::Array(items) => items.is_empty(),
        _ => false,
    }
}

/// Counts of one program over many records, and the first differences.
#[derive(Default)]
pub struct Tally {
    pub values: usize,
    /// The values that hold something.
    pub filled: usize,
    pub errors: usize,
    pub differ_on_value: usize,
    pub differ_on_error: usize,
    /// Calls the grippo path left to the stdlib.
    pub fallbacks: u64,
    /// Calls the grippo path settled.
    pub settled: u64,
    pub first: Vec<String>,
}

impl Tally {
    pub fn total(&self) -> usize {
        self.values + self.errors
    }

    pub fn differ(&self) -> usize {
        self.differ_on_value + self.differ_on_error
    }
}

/// Run `source` both ways over `inputs`, counting agreement split by whether
/// the stdlib gave a value or an error.
pub fn compare(source: &str, inputs: impl IntoIterator<Item = Value>) -> Tally {
    let reference = stdlib(source);
    let ours = swapped(source);
    let mut tally = Tally::default();
    let fallbacks = grippo::fallbacks();
    let settled = grippo::settled();
    for v in inputs {
        let want = run(&reference, &v);
        let got = run(&ours, &v);
        let same = want == got;
        tally.filled += usize::from(want.0.as_ref().is_ok_and(|given| !is_empty(given)));
        match (is_error(&want.0), same) {
            (false, true) => tally.values += 1,
            (true, true) => tally.errors += 1,
            (false, false) => {
                tally.values += 1;
                tally.differ_on_value += 1;
            }
            (true, false) => {
                tally.errors += 1;
                tally.differ_on_error += 1;
            }
        }
        if !same && tally.first.len() < 8 {
            tally
                .first
                .push(format!("input {v:?}\n  stdlib {want:?}\n  grippo {got:?}"));
        }
    }
    tally.fallbacks = grippo::fallbacks() - fallbacks;
    tally.settled = grippo::settled() - settled;
    tally
}

/// The stdlib failed the call: the program failed, or it caught the error as
/// the `[out, err]` pair the error-assigning programs return.
pub fn is_error(outcome: &Result<Value, String>) -> bool {
    match outcome {
        Err(_) => true,
        Ok(Value::Array(pair)) if pair.len() == 2 => !pair[1].is_null(),
        Ok(_) => false,
    }
}
