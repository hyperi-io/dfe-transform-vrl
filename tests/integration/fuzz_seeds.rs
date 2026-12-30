// Project:   dfe-transform-vrl
// File:      tests/integration/fuzz_seeds.rs
// Purpose:   Run every fuzz target body over its committed seeds on stable
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The libFuzzer targets need nightly. This runs the same bodies over every
//! file in `fuzz/corpus/<target>/`, so CI catches a seed or a crash
//! regression that panics again.

use std::path::Path;

use crate::fuzz_bodies as bodies;

type Body = fn(&[u8]);

const TARGETS: &[(&str, Body)] = &[
    ("event_roundtrip", bodies::event_roundtrip),
    ("grippo_csv", bodies::grippo_csv),
    ("grippo_kv", bodies::grippo_kv),
    ("enrichment_load", bodies::enrichment_load),
];

/// An input past a function's limit is one the two compared functions answer
/// differently by design.
#[test]
fn a_comparing_target_skips_an_input_past_the_limit() {
    let over: [(Body, usize); 2] = [
        (bodies::grippo_csv, (1 << 20) + 1),
        (bodies::grippo_kv, (128 << 10) + 1),
    ];
    for (body, len) in over {
        body(&vec![b'a'; len]);
    }
}

#[test]
fn every_target_survives_its_seeds() {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/corpus");
    for (name, body) in TARGETS {
        let dir = corpus.join(name);
        let mut seeds = 0;
        for entry in std::fs::read_dir(&dir).expect("seed directory") {
            let path = entry.expect("seed entry").path();
            let data = std::fs::read(&path).expect("seed file");
            body(&data);
            seeds += 1;
        }
        assert!(seeds > 0, "{name} has no seeds in {}", dir.display());
    }
}
