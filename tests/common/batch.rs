// Project:   dfe-transform-vrl
// File:      tests/common/batch.rs
// Purpose:   A batch of events through one VRL program, for the integration tests
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `run_vrl` over a slice of events.

use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::compiler::Program;
use vrl::value::Value;

/// Run `events` through `program` one by one, each as `(index, result)`.
///
/// A failed event is a result, not a stop: the rest still run, as they do in the pipeline.
pub fn run_vrl_batch(
    program: &Program,
    events: &mut [Value],
) -> Vec<(usize, Result<Value, dfe_transform_vrl::Error>)> {
    events
        .iter_mut()
        .enumerate()
        .map(|(idx, event)| (idx, run_vrl(program, event)))
        .collect()
}
