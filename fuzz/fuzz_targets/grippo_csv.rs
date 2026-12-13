// Project:   dfe-transform-vrl
// File:      fuzz/fuzz_targets/grippo_csv.rs
// Purpose:   Fuzz target for the grippo_csv body
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::grippo_csv(data));
