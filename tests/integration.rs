// Project:   dfe-transform-vrl
// File:      tests/integration.rs
// Purpose:   Single-binary integration test entry point
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::needless_raw_string_hashes,
    clippy::manual_is_multiple_of,
    clippy::redundant_clone,
    clippy::single_range_in_vec_init,
    clippy::missing_docs_in_private_items,
    clippy::doc_markdown,
    clippy::too_many_lines,
    clippy::missing_const_for_fn
)]

//! Integration tests -- single binary with submodules.
//!
//! Consolidates all integration tests into one compilation unit for ~3x
//! faster link times vs separate `tests/*.rs` files.

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/config.rs"]
mod config;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/enrichment.rs"]
mod enrichment;

// Shared with the e2e binary, which grades the same cases through a real
// broker. Declared here rather than under `common/mod.rs` so the integration
// binary does not pull in the container helpers it never uses.
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "common/filebeat.rs"]
mod filebeat_cases;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/enrichment_contract.rs"]
mod enrichment_contract;

// Only the MMDB contract tests use it, and those are feature-gated.
#[cfg(feature = "enrichment-mmdb")]
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/mmdb_fixture.rs"]
mod mmdb_fixture;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/filebeat_pipeline.rs"]
mod filebeat_pipeline;

// Also brings in tests/common/grippo_compare.rs, so neither is loaded twice.
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../fuzz/fuzz_targets/bodies.rs"]
mod fuzz_bodies;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/grippo_equivalence.rs"]
mod grippo_equivalence;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/bounded_functions.rs"]
mod bounded_functions;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/vrl_edge_cases.rs"]
mod vrl_edge_cases;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/vrl_realworld.rs"]
mod vrl_realworld;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/vrl_transforms.rs"]
mod vrl_transforms;

// Not feature-gated. A `#[cfg(feature = ...)]` on a feature outside the
// default set is compiled away by hyperi-ci's `features: default`, which
// deletes these pipeline tests from every CI run rather than failing.
// MemoryTransport arrives as a dev-dependency so the module always builds.
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/pipeline_memory.rs"]
mod pipeline_memory;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/fuzz_seeds.rs"]
mod fuzz_seeds;

#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/vrl_deep.rs"]
mod vrl_deep;

// `run_vrl` over a slice of events, for the VRL transform tests.
#[path = "common/batch.rs"]
mod batch;

// The file DLQ's entries, shared with the e2e binary.
#[allow(clippy::unwrap_used)]
#[path = "common/dlq.rs"]
mod dlq;

// The binary as a Command with its telemetry switched off, shared with the
// smoke and e2e binaries.
#[path = "common/offline.rs"]
mod offline;

// Host ports below 10240 for the listeners the direct-transport tests start.
#[allow(clippy::expect_used)]
#[path = "common/ports.rs"]
mod ports;

// The direct transport: a Push listener in, a gRPC sink out, no broker.
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "integration/direct_transport.rs"]
mod direct_transport;
