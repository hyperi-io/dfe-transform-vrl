// Project:   dfe-transform-vrl
// File:      benches/instr/main.rs
// Purpose:   Instruction counts for the pipeline's record path, one workload a module set
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is a poll of filebeat module lines, taken through the bundled pipeline one stage further an
//! arm. Gungraun counts each arm's N iterations in perf direct mode, and bench-harness
//! keeps setup and teardown outside the count:
//!
//! ```text
//! cargo bench --bench instr --features jemalloc -- --default-tool=perf --nocapture
//! ```

#![allow(
    missing_docs,
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]
#![allow(
    clippy::significant_drop_tightening,
    reason = "the library_benchmark macro holds its lock to the end of each bench function"
)]

#[cfg(all(feature = "jemalloc", target_os = "linux"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::w1;

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = if cfg!(feature = "jemalloc") {
        Allocator::Named("jemalloc")
    } else {
        Allocator::glibc()
    };

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [("W1", "w1_filebeat", w1::arms())];
        bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT))
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b36("control_copy_batch_b36")]
    #[bench::deserialize_batch_b36("deserialize_batch_b36")]
    #[bench::run_batch_b36("run_batch_b36")]
    #[bench::serialize_batch_b36("serialize_batch_b36")]
    fn w1_filebeat(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(name = instr, benchmarks = [w1_filebeat]);
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}
