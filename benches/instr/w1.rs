// Project:   dfe-transform-vrl
// File:      benches/instr/w1.rs
// Purpose:   W1, a poll of filebeat module lines through the bundled pipeline
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One poll of B filebeat events, 36 cases of three modules, taken a stage further by each arm in
//! the order the pipeline runs them. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b36`: a copy of each payload, which no pipeline change touches. A copied record.
//! - `deserialize_batch_b36`: each payload read into a VRL value. A read value.
//! - `run_batch_b36`: the bundled filebeat program run over each value. A run value.
//! - `serialize_batch_b36`: each run value written back as JSON. A written payload.

use bench_harness::Arm;

use crate::sinks::{self, ArmSpec, copy_step, deserialize_step, run_step, serialize_step};

/// N: the polls each arm counts.
const N: usize = 200;

/// B: the events one poll carries.
const B: usize = 36;

/// Each arm's name, path, step and digest. The digest is the bytes one step makes: the payloads
/// for the copy and the read, the programs that ran for the run, and the written payloads for the
/// serialise. A unit test holds each to the fixtures.
const ARMS: [ArmSpec; 4] = [
    ("control_copy_batch_b36", "control", copy_step, 9_219),
    ("deserialize_batch_b36", "json", deserialize_step, 9_219),
    ("run_batch_b36", "json, filebeat", run_step, 36),
    (
        "serialize_batch_b36",
        "json, filebeat, serialised",
        serialize_step,
        33_016,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    sinks::arms(&ARMS, N, B)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, B};
        use crate::sinks::{output_lengths, records, total};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            let lines = records("w1/events.ndjson", B);
            let input: u64 = lines.iter().map(|l| l.len() as u64).sum();
            let written: u64 = output_lengths(&lines).iter().map(|l| *l as u64).sum();
            let expected = [input, input, B as u64, written];
            for ((name, _, _, digest), bytes) in ARMS.into_iter().zip(expected) {
                let bytes = total(bytes, 1);
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
