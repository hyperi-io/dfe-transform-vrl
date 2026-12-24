<!--
  Project:      dfe-transform-vrl
  File:         docs/performance.md
  Purpose:      Instruction counts for the pipeline's record path
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Performance counts

The `instr` bench counts the instructions an operation of the pipeline's record path costs, on fixed fixtures and one quiet host. Every count table shares this provenance:

- CPU: x86_64, a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one logical CPU on each of two performance cores, their SMT siblings idle. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Host for the current rows: none. No quiet-host `table` run has counted these arms yet, so the tables carry no counts.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO and unwinding panics. The shipped release build adds fat LTO, PGO and BOLT, so a count here is not the shipped binary's.
- Allocator: jemalloc, through the `jemalloc` feature, as shipped.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

On the quiet bench mule, in this order:

1. Take the lease, `hyperi-ai coord lease take bench-<mule> --mode exclusive`, and read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `cargo bench --bench instr --features jemalloc --no-run`.
4. Pick one logical CPU on each of two physical performance cores (`/sys/devices/cpu_core/cpus`, cores from the `lscpu -e` CORE column) and leave their SMT siblings idle.
5. Warm both together for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each.
6. Run pinned to both, with `perf` on `PATH` and the `gungraun-runner` `Cargo.lock` resolves (`hyperi-ci bench install-runner`).
7. Read `hyperi-ai herd top <mule>` each minute of the run and `coord lease show` after it, then release the lease.

Steps 2 to 6 can go as one `hyperi-ai remote run --bench --host <mule> -- <cmd>` job. The `bench:` block in `.hyperi-ci.yaml` names the target and its features for the `hyperi-ci bench` verbs. `hyperi-ci bench table --before <rev> --after <rev> --build-only --out <dir>` builds both revisions into one bundle, `--wait-load <dir> --cpus <a>,<b>` waits for a quiet host and warms the CPUs, and `--reuse <dir> --cpus <a>,<b>` reads both sides in three ABBA blocks and writes `table.tsv`. A repo with no baseline adds `--first-baseline` to the build and the read. Without the verbs:

```bash
taskset -c <a>,<b> cargo bench --bench instr --features jemalloc -- --default-tool=perf --nocapture
```

perf's `cpu_core` and `cpu_atom` lines are summed. The harness is `bench-harness`, a dev-dependency on bench-harness-rs at the rev `Cargo.toml` pins. Fixtures come from `BENCH_FIXTURES`, else `corpus` beside the executable, else `benches/instr/fixtures` when cargo started the bench.

Each arm's setup warms one step. The arm's digest, the bytes of one step, is committed in its workload's `ARMS` table because the harness reads it before any fixture is open. A unit test holds each digest to the fixtures, so a fixture change fails `cargo nextest run --test instr_digests` with the new value. Teardown checks the count is N x B, the bytes the steps made and the thread set, then appends one `BENCH_ROW` JSON line, record `observed`, to the file `BENCH_ROWS_FILE` names. The row's `cpus` has the pinned CPUs, their SMT siblings and their `/proc/stat` ticks across the counted run.

With `BENCH_ROWS_FILE` set, a run that can't be pinned to a performance core, or can't read `/proc/stat`, fails. With it unset, the checks still run, no row is written and stderr says so. The run writes an `inventory` row an arm to `instr-inventory.jsonl` in Gungraun's home, `target/gungraun` under cargo. Rows the bench host counts under a confirmed lease go in [performance.tsv](performance.tsv), one row an arm a revision. The fixtures and how their expected files are made are in [the fixtures README](../benches/instr/fixtures/README.md).

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

## Tried and lost

None yet.

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is one poll of B = 36 filebeat events, one for each case in `tests/fixtures/filebeat/cases.yaml` (`benches/instr/fixtures/w1/events.ndjson`), across three modules: Cisco Meraki, Cisco IOS and Cisco Umbrella. Each arm takes it one stage further, in the order the pipeline runs them. The program is the bundled `pipelines/filebeat/filebeat.vrl`, compiled with its timezone table as the service compiles it.

<!-- doclint-disable-start DOC-TABLE-1 -->
| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---:|---:|---|---:|---|---|---|---|---|---|
| `control_copy_batch_b36` | A copy of each payload, the drift check no pipeline change touches | control | 200 | 36 | batch | - | - | - | - | - | no | - |
| `deserialize_batch_b36` | Each payload read into a VRL value | json | 200 | 36 | batch | - | - | - | - | - | no | - |
| `run_batch_b36` | The bundled filebeat program run over each value | json, filebeat | 200 | 36 | batch | - | - | - | - | - | no | - |
| `serialize_batch_b36` | Each run value written back as JSON | json, filebeat, serialised | 200 | 36 | batch | - | - | - | - | - | no | - |
<!-- doclint-disable-end -->

The arms run on one thread with no runtime. Outside every arm: the Kafka or gRPC consume, the worker pool's batching, the sink and the dead-letter path.

W1 path files: `src/pipeline.rs` (`deserialize_event` and `serialize_event`), `src/engine/runner.rs`, `src/engine/grippo/` and `pipelines/filebeat/filebeat.vrl`.

## Criterion benches

The `vrl_functions`, `filebeat` and `enrichment` benches time, not count, the swapped VRL functions, the bundled pipeline per module and the enrichment table lookups:

```bash
cargo bench --bench filebeat
```
