// Project:   dfe-transform-vrl
// File:      tests/integration/pipeline_memory.rs
// Purpose:   Full-pipeline integration tests using MemoryTransport (no Kafka)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! End-to-end pipeline tests that exercise the WorkBatch governed engine driver
//! ([`pipeline::run_governed_pipeline`]) using in-memory channels instead of
//! Kafka. These cover the hot path that normally requires a running broker.
//!
//! scalo's MemoryTransport arrives via the `scalo` DEV-dependency, so this
//! module always compiles. Each test spins up a send-half (to simulate
//! upstream producers) and a receive-half (to observe the pipeline's sink
//! output).
//!
//! The engine carries NO byte budget (no governor here), so `run_governed`
//! delegates to the whole-batch `run_workbatch` loop. Shutdown is driven by a
//! [`CancellationToken`] (the driver returns cleanly on cancel). Sends pass
//! owned [`Bytes`]; the sink output is read as `WorkBatch.records`.

#![expect(
    clippy::significant_drop_tightening,
    reason = "a test's dead letter queue has to outlive the pipeline it serves"
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::Bytes;

use crate::dlq::dlq_entries;
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::metrics::TransformMetrics;
use dfe_transform_vrl::pipeline::run_governed_pipeline;
use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver, TransportSender};
use scalo::worker::engine::BatchProcessingConfig;
use scalo::worker::{AdaptiveWorkerPool, BatchEngine, WorkerPoolConfig};
use tokio_util::sync::CancellationToken;

/// The two ends of a pipeline under test, and what stops it.
struct Harness {
    source: Arc<MemoryTransport>,
    sink: Arc<MemoryTransport>,
    shutdown: CancellationToken,
}

impl Harness {
    fn new() -> Self {
        let cfg = MemoryConfig {
            buffer_size: 10_000,
            recv_timeout_ms: 10,
            ..MemoryConfig::default()
        };
        let source = Arc::new(MemoryTransport::new(&cfg).expect("memory transport"));
        let sink = Arc::new(MemoryTransport::new(&cfg).expect("memory transport"));

        Self {
            source,
            sink,
            shutdown: CancellationToken::new(),
        }
    }

    /// Inject a JSON message as if produced by an upstream service.
    async fn send_json(&self, json: &str) {
        let result = self
            .source
            .send("", Bytes::copy_from_slice(json.as_bytes()))
            .await;
        assert!(
            matches!(result, scalo::transport::SendResult::Ok),
            "send failed: {result:?}"
        );
    }

    /// Drain pending records from the sink -- returns up to `max` payloads.
    async fn drain_sink(&self, max: usize) -> Vec<Vec<u8>> {
        let batch = self.sink.recv(max).await.unwrap_or_else(|_| {
            scalo::transport::WorkBatch::<<MemoryTransport as TransportReceiver>::Token>::empty()
        });
        batch
            .records
            .into_iter()
            .map(|r| r.payload.to_vec())
            .collect()
    }

    /// Read the sink until `want` payloads are in or 10 s pass, then once
    /// more so an extra payload shows.
    async fn collect(&self, want: usize) -> Vec<Vec<u8>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut out = Vec::new();
        while out.len() < want && tokio::time::Instant::now() < deadline {
            out.extend(self.drain_sink(1_000).await);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        out.extend(self.drain_sink(1_000).await);
        out
    }

    /// Stop the pipeline.
    fn shutdown(&self) {
        self.shutdown.cancel();
    }
}

/// Build and compile a VRL program from source.
fn compile_program(source: &str) -> Arc<vrl::compiler::Program> {
    let result = compile_vrl(source, None).expect("VRL compile");
    Arc::new(result.program)
}

/// A stand-alone batch engine with no byte budget -> whole-batch loop.
///
/// Builds the pool with an EXPLICIT 1-thread config (valid on any core count)
/// rather than `BatchEngine::new`, whose `WorkerPoolConfig::default()` derives
/// the bounds from `available_parallelism` and panics on a 1-core CI sandbox
/// (`min_threads > max_threads`).
fn engine() -> Arc<BatchEngine> {
    let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
        min_threads: 1,
        max_threads: 1,
        ..Default::default()
    }));
    let engine = BatchEngine::with_pool(pool, BatchProcessingConfig::default());
    Arc::new(engine.with_dlq(Arc::new(scalo::dlq::Dlq::disabled())))
}

/// Give `eng` the DLQ the service builds with no broker: files under `dir`.
async fn file_dlq(eng: &BatchEngine, dir: &std::path::Path) -> scalo::dlq::Dlq {
    let mut config = dfe_transform_vrl::config::Config::default();
    config.source.transport = dfe_transform_vrl::config::Transport::Direct;
    config.sink.transport = dfe_transform_vrl::config::Transport::Direct;
    config.dlq.file.path = dir.to_path_buf();
    dfe_transform_vrl::pipeline::with_dead_letter_queue(eng, &config)
        .await
        .unwrap()
}

/// The dead letters under `dir` are `want`, in order: each payload as it arrived,
/// with a reason that contains the text beside it.
fn assert_dead(dir: &std::path::Path, want: &[(&str, &str)]) {
    let mut held: Vec<(String, String)> = dlq_entries(dir)
        .into_iter()
        .map(|entry| {
            let payload = String::from_utf8_lossy(&entry.payload).into_owned();
            (payload, entry.reason)
        })
        .collect();
    held.sort_unstable();
    assert_eq!(held.len(), want.len());
    for ((payload, reason), (arrived, why)) in held.iter().zip(want) {
        assert!(payload == arrived, "{reason}");
        assert!(reason.contains(why), "{reason}");
    }
}

#[tokio::test]
async fn test_pipeline_passes_json_through_identity_vrl() {
    let h = Harness::new();
    h.send_json(r#"{"id": "evt-1", "value": 42}"#).await;
    h.send_json(r#"{"id": "evt-2", "value": 100}"#).await;

    // Identity VRL -- no mutation
    let prog = compile_program(".");

    // Run the pipeline in the background
    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    assert_eq!(out.len(), 2, "expected 2 messages to pass through");
    // Events should be valid JSON with the same ids
    let payloads: Vec<String> = out
        .iter()
        .map(|p| String::from_utf8_lossy(p).to_string())
        .collect();
    assert!(payloads.iter().any(|p| p.contains("evt-1")));
    assert!(payloads.iter().any(|p| p.contains("evt-2")));
}

#[tokio::test]
async fn test_pipeline_transforms_events_with_vrl_mutation() {
    let h = Harness::new();
    h.send_json(r#"{"id": "a", "level": "info", "msg": "hello"}"#)
        .await;
    h.send_json(r#"{"id": "b", "level": "warn", "msg": "careful"}"#)
        .await;

    // Upper-case the level field, add a transformed flag
    let prog = compile_program(".level = upcase!(string!(.level)); .transformed = true");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    assert_eq!(out.len(), 2);
    let all = out
        .iter()
        .map(|p| String::from_utf8_lossy(p).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(all.contains("INFO"), "level should be uppercased: {all}");
    assert!(all.contains("WARN"));
    assert!(all.contains("transformed"));
}

#[tokio::test]
async fn test_pipeline_vrl_abort_drops_message() {
    let h = Harness::new();
    // Three events: two should pass, one should abort
    h.send_json(r#"{"id": "keep-1", "drop": false}"#).await;
    h.send_json(r#"{"id": "drop-1", "drop": true}"#).await;
    h.send_json(r#"{"id": "keep-2", "drop": false}"#).await;

    let prog = compile_program("if .drop == true { abort }");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    // Only the two keep-* events should land in the sink
    assert_eq!(out.len(), 2, "abort should drop one event");
    let all = out
        .iter()
        .map(|p| String::from_utf8_lossy(p).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(all.contains("keep-1"));
    assert!(all.contains("keep-2"));
    assert!(!all.contains("drop-1"));
}

#[tokio::test]
async fn test_pipeline_skips_malformed_json_but_continues() {
    let h = Harness::new();
    h.send_json(r#"{"id": "good-1", "value": 1}"#).await;
    // Intentional malformed JSON
    h.source
        .send("", Bytes::from_static(b"{not valid json{"))
        .await;
    // One value past what a record may hold
    let too_many = format!("[{}]", vec!["0"; 749_999].join(","));
    h.send_json(&too_many).await;
    h.send_json(r#"{"id": "good-2", "value": 2}"#).await;

    let prog = compile_program(".");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let dir = tempfile::tempdir().unwrap();
    let eng = engine();
    let dlq = file_dlq(&eng, dir.path()).await;
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();
    dlq.shutdown().await.unwrap();

    assert_dead(
        dir.path(),
        &[
            (&too_many, "JSON values"),
            ("{not valid json{", "payload is not JSON"),
        ],
    );
    assert_eq!(out.len(), 2, "both good events pass through");
    let all = out
        .iter()
        .map(|p| String::from_utf8_lossy(p).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(all.contains("good-1"));
    assert!(all.contains("good-2"));
}

/// The test has its process to itself under nextest, so its peak is its own.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_very_large_refused_record_is_filed_whole_in_bounded_memory() {
    let peak = || {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"));
        let kib: usize = line
            .unwrap()
            .trim()
            .trim_end_matches(" kB")
            .parse()
            .unwrap();
        kib << 10
    };
    let h = Harness::new();
    let huge: String = ('a'..='z').cycle().take(8 << 20).collect();
    let dir = tempfile::tempdir().unwrap();
    let eng = engine();
    let dlq = file_dlq(&eng, dir.path()).await;
    let before = peak();
    h.send_json(&huge).await;
    h.send_json(r#"{"id": "after"}"#).await;

    let prog = compile_program(".");
    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(1).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();
    dlq.shutdown().await.unwrap();
    let grown = peak() - before;

    assert_eq!(out.len(), 1);
    assert_dead(dir.path(), &[(&huge, "payload is not JSON")]);
    // The bound the block's parsed values are held to in the pipeline's memory test.
    let bound = 16 * 250_000 * size_of::<vrl::value::Value>() / 2;
    assert!(grown < bound, "grew {grown} of {bound} bytes");
}

#[tokio::test]
async fn test_pipeline_vrl_runtime_error_skips_event() {
    let h = Harness::new();
    // Second event triggers string! on an integer -> runtime error
    h.send_json(r#"{"id": "s1", "name": "alice"}"#).await;
    h.send_json(r#"{"id": "s2", "name": 42}"#).await;
    // One byte past what `split` takes
    let too_long = format!(r#"{{"id": "s4", "name": "{}"}}"#, "a".repeat((1 << 20) + 1));
    h.send_json(&too_long).await;
    h.send_json(r#"{"id": "s3", "name": "bob"}"#).await;

    // Infallible coercion -- fails for numeric input
    let prog = compile_program(".name = upcase!(string!(.name))\n.words = split!(.name, \" \")");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let dir = tempfile::tempdir().unwrap();
    let eng = engine();
    let dlq = file_dlq(&eng, dir.path()).await;
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();
    dlq.shutdown().await.unwrap();

    assert_dead(
        dir.path(),
        &[
            (r#"{"id": "s2", "name": 42}"#, "expected string"),
            (&too_long, "longer than"),
        ],
    );
    assert_eq!(out.len(), 2, "s1 and s3 pass through");
    let all = out
        .iter()
        .map(|p| String::from_utf8_lossy(p).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(all.contains("ALICE"));
    assert!(all.contains("BOB"));
    assert!(!all.contains(r#""name":42"#));
}

#[tokio::test]
async fn test_pipeline_large_batch_of_mixed_events() {
    let h = Harness::new();

    // 100 events: 50 normal, 25 with abort, 25 with runtime errors
    for i in 0..100 {
        let drop = i % 4 == 1;
        let bad = i % 4 == 2;
        let value = if bad {
            serde_json::json!({"id": format!("e{i}"), "drop": drop, "name": 42})
        } else {
            serde_json::json!({"id": format!("e{i}"), "drop": drop, "name": format!("name-{i}")})
        };
        h.send_json(&value.to_string()).await;
    }

    let prog = compile_program(
        r#"
        if .drop == true { abort }
        .name = upcase!(string!(.name))
        "#,
    );

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let dir = tempfile::tempdir().unwrap();
    let eng = engine();
    let dlq = file_dlq(&eng, dir.path()).await;
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(50).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();
    dlq.shutdown().await.unwrap();

    // By id, so a repeated record can't stand in for a lost one.
    let id = |payload: &[u8]| {
        let record: serde_json::Value = serde_json::from_slice(payload).unwrap();
        record["id"].as_str().unwrap().to_string()
    };
    let every_fourth = |from: usize| (from..100).step_by(4).map(|i| format!("e{i}"));
    let delivered: BTreeSet<String> = out.iter().map(|p| id(p)).collect();
    assert_eq!(delivered, every_fourth(0).chain(every_fourth(3)).collect());
    let dead: BTreeSet<String> = dlq_entries(dir.path())
        .iter()
        .map(|entry| id(&entry.payload))
        .collect();
    assert_eq!(dead, every_fourth(2).collect());
}

/// `{"id": "mp-1"}` as a MessagePack map: fixmap(1), fixstr(2) "id",
/// fixstr(4) "mp-1".
const MESSAGEPACK_RECORD: &[u8] = b"\x81\xa2id\xa4mp-1";

#[tokio::test]
async fn test_pipeline_refuses_a_messagepack_record() {
    let h = Harness::new();
    h.send_json(r#"{"id": "json-1"}"#).await;
    let sent = h
        .source
        .send("", Bytes::from_static(MESSAGEPACK_RECORD))
        .await;
    assert!(matches!(sent, scalo::transport::SendResult::Ok), "{sent:?}");
    h.send_json(r#"{"id": "json-2"}"#).await;

    let prog = compile_program(r#".tag = "tagged""#);

    // A real recorder, so the refusal's count can be read back.
    let manager = scalo::metrics::MetricsManager::new("test_refuses_messagepack");
    let transform_metrics = Arc::new(TransformMetrics::new(&manager, "0.1.0", "testcommit"));

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &transform_metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(2).await;
    h.shutdown();
    pipeline
        .await
        .unwrap()
        .expect("a refused record must not stop the pipeline");

    // Refused, never passed on: only the two JSON records reach the sink.
    assert_eq!(out.len(), 2, "the MessagePack record was passed on");
    for payload in &out {
        let val: serde_json::Value =
            serde_json::from_slice(payload).expect("the sink carries JSON only");
        assert_eq!(val["tag"], "tagged");
        assert_ne!(val["id"], "mp-1");
    }

    // Counted as a deserialise error, and not counted as a received JSON record.
    let rendered = manager.render();
    let series = |name: &str, label: &str| {
        rendered
            .lines()
            .find(|line| line.contains(name) && line.contains(label))
            .unwrap_or_else(|| panic!("no {name} {label} series in:\n{rendered}"))
            .rsplit(' ')
            .next()
            .map(str::to_owned)
    };
    assert_eq!(
        series("records_error_total", r#"stage="deserialise""#).as_deref(),
        Some("1"),
        "the refusal is counted once"
    );
    assert_eq!(
        series("records_format_total", r#"format="json""#).as_deref(),
        Some("2"),
        "only the JSON records count as parsed"
    );
}

#[tokio::test]
async fn test_pipeline_shutdown_stops_loop_promptly() {
    let h = Harness::new();
    let prog = compile_program(".");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    // Start with no events -- pipeline should idle, then shut down quickly
    tokio::time::sleep(Duration::from_millis(50)).await;
    h.shutdown();

    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(2), pipeline).await;
    let elapsed = start.elapsed();

    assert!(result.is_ok(), "pipeline did not shut down within 2s");
    assert!(
        elapsed < Duration::from_secs(1),
        "shutdown took too long: {elapsed:?}"
    );
}

#[tokio::test]
async fn test_pipeline_routes_to_sink_topic() {
    // The sender's `key` is the destination topic, so every record routes on
    // the sink topic, whatever it holds.
    let h = Harness::new();
    h.send_json(r#"{"id":"e1","org_id":"tenant-a","x":1}"#)
        .await;
    h.send_json(r#"{"id":"e2","org_id":"tenant-b","x":2}"#)
        .await;

    let prog = compile_program(".");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut records = Vec::new();
    while records.len() < 2 && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = h.sink.recv(10).await {
            records.extend(batch.records);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    assert_eq!(records.len(), 2);
    // Every record routes to the sink topic.
    for record in &records {
        assert_eq!(record.key.as_deref(), Some("out"));
    }
    // The org_ids survive in the payload (just not as the routing key).
    let all = records
        .iter()
        .map(|r| String::from_utf8_lossy(&r.payload).to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(all.contains("tenant-a"));
    assert!(all.contains("tenant-b"));
}

#[tokio::test]
async fn test_pipeline_empty_source_idles_quietly() {
    let h = Harness::new();
    let prog = compile_program(".");

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    // No events -- should loop quietly, then shut down cleanly
    tokio::time::sleep(Duration::from_millis(200)).await;
    let out = h.drain_sink(10).await;
    h.shutdown();
    let result = tokio::time::timeout(Duration::from_secs(2), pipeline).await;

    assert!(result.is_ok(), "pipeline should shut down cleanly");
    assert_eq!(out.len(), 0, "no events should appear in sink");
}

#[tokio::test]
async fn test_pipeline_stress_1000_events() {
    let h = Harness::new();

    for i in 0..1_000 {
        h.send_json(&format!(
            r#"{{"id":"stress-{i}","level":"info","payload":"data-{i}"}}"#
        ))
        .await;
    }

    let prog = compile_program(
        r#"
        .level = upcase!(string!(.level))
        .processed_at = "2026-04-16T00:00:00Z"
        "#,
    );

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let all_out = h.collect(1_000).await;
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    assert_eq!(
        all_out.len(),
        1_000,
        "all 1000 events must be delivered (at-least-once)"
    );

    // Spot-check a few for correctness
    let first = String::from_utf8_lossy(&all_out[0]).to_string();
    assert!(first.contains("INFO"));
    assert!(first.contains("processed_at"));
}

#[tokio::test]
async fn test_pipeline_with_worker_pool_parallel_processing() {
    use scalo::worker::{AdaptiveWorkerPool, WorkerPoolConfig};

    let h = Harness::new();
    for i in 0..50 {
        h.send_json(&format!(r#"{{"id":"e{i}","n":{i}}}"#)).await;
    }

    // Non-trivial VRL so there's actual work to parallelise
    let prog = compile_program(
        r#"
        .doubled = int!(.n) * 2
        .label = if int!(.n) > 25 { "high" } else { "low" }
        "#,
    );

    // min_threads: 1 so the config stays valid on a 1-core CI sandbox, where
    // max_threads resolves down to the single available core (min 2 > max 1
    // would otherwise panic). max_threads 4 still parallelises where cores allow.
    let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
        min_threads: 1,
        max_threads: 4,
        ..Default::default()
    }));

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let metrics = Arc::new(TransformMetrics::default());
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &metrics,
            ready,
            shutdown,
            Some(pool),
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(50).await;
    h.shutdown();
    tokio::time::timeout(Duration::from_secs(30), pipeline)
        .await
        .expect("the pipeline stops")
        .unwrap()
        .unwrap();

    assert_eq!(
        out.len(),
        50,
        "all events should be processed by worker pool"
    );
    // Verify VRL ran -- doubled field present
    let first = String::from_utf8_lossy(&out[0]).to_string();
    assert!(first.contains("doubled"));
    assert!(first.contains("label"));
}

// The clock moves only when nothing can run, so the pipeline meets the full
// sink before the first read makes room.
#[tokio::test(start_paused = true)]
async fn a_full_sink_holds_the_block_until_the_reader_makes_room() {
    // The sink holds one block and starts part full, so the first send falls short.
    let source = Arc::new(
        MemoryTransport::new(&MemoryConfig {
            buffer_size: 1_000,
            recv_timeout_ms: 10,
            ..MemoryConfig::default()
        })
        .expect("memory transport"),
    );
    let sink = Arc::new(
        MemoryTransport::new(&MemoryConfig {
            buffer_size: 20,
            recv_timeout_ms: 10,
            ..MemoryConfig::default()
        })
        .expect("memory transport"),
    );
    let h = Harness {
        source,
        sink,
        shutdown: CancellationToken::new(),
    };
    for _ in 0..5 {
        let filled = h.sink.send("", Bytes::from_static(b"earlier")).await;
        assert!(matches!(filled, scalo::transport::SendResult::Ok));
    }
    for i in 0..20 {
        h.send_json(&format!(r#"{{"id":"b{i}"}}"#)).await;
    }

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            compile_program("."),
            &Arc::new(TransformMetrics::default()),
            Arc::new(AtomicBool::new(false)),
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(500)).await;
    let refused = h.sink.send("", Bytes::from_static(b"earlier")).await;
    assert!(
        matches!(refused, scalo::transport::SendResult::Backpressured),
        "the pipeline never filled the sink: {refused:?}"
    );

    // A resend after a full sink may repeat a payload, never lose one.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 21 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
        seen.extend(h.drain_sink(10).await);
    }
    h.shutdown();
    pipeline.await.unwrap().unwrap();

    seen.remove(b"earlier".as_slice());
    assert_eq!(seen.len(), 20, "a block sent into a full sink lost records");
}

#[tokio::test]
async fn test_pipeline_with_real_metrics_recorder() {
    // Exercise the ServiceMetrics / layered-groups recording branches by using
    // TransformMetrics::new() with a real MetricsManager rather than the
    // test-default (which has all layers as None).
    let h = Harness::new();
    for i in 0..5 {
        h.send_json(&format!(r#"{{"id":"m{i}","level":"info"}}"#))
            .await;
    }

    let prog = compile_program(r#".tag = "metricated""#);

    let manager = scalo::metrics::MetricsManager::new("test_pipeline_dfe_transform_vrl_real");
    let transform_metrics = Arc::new(TransformMetrics::new(&manager, "0.1.0", "testcommit"));

    let source = Arc::clone(&h.source);
    let sink = Arc::clone(&h.sink);
    let shutdown = h.shutdown.clone();
    let eng = engine();
    let pipeline = tokio::spawn(async move {
        let ready = Arc::new(AtomicBool::new(false));
        run_governed_pipeline(
            &eng,
            &*source,
            &*sink,
            prog,
            &transform_metrics,
            ready,
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let out = h.collect(5).await;
    h.shutdown();
    tokio::time::timeout(Duration::from_secs(30), pipeline)
        .await
        .expect("the pipeline stops")
        .unwrap()
        .unwrap();

    assert_eq!(
        out.len(),
        5,
        "all events should be metricated and delivered"
    );
}

/// A record the sink would refuse for good goes to the DLQ the config names.
/// The sink here is a gRPC client with a 256-byte ceiling and no server, so the
/// screen dead-letters the record before anything is sent.
#[tokio::test]
async fn a_record_the_sink_refuses_for_good_goes_to_the_dlq() {
    let dir = tempfile::tempdir().unwrap();
    let eng = engine();
    let dlq = file_dlq(&eng, dir.path()).await;

    let mut grpc = scalo::transport::grpc::GrpcConfig::client("http://127.0.0.1:1");
    grpc.max_message_size = 256;
    let sink = scalo::transport::grpc::GrpcTransport::new(&grpc)
        .await
        .unwrap();

    let h = Harness::new();
    let big = format!(r#"{{"id":"too-big","pad":"{}"}}"#, "x".repeat(1024));
    h.send_json(&big).await;

    let source = Arc::clone(&h.source);
    let shutdown = h.shutdown.clone();
    let pipeline = tokio::spawn(async move {
        run_governed_pipeline(
            &eng,
            &*source,
            &sink,
            compile_program("."),
            &Arc::new(TransformMetrics::default()),
            Arc::new(AtomicBool::new(false)),
            shutdown,
            None,
            "out".to_string(),
        )
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while dlq_entries(dir.path()).is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.shutdown();
    pipeline.await.unwrap().unwrap();
    dlq.shutdown().await.unwrap();

    let entries = dlq_entries(dir.path());
    assert_eq!(entries.len(), 1, "{entries:?}");
    let payload = String::from_utf8_lossy(&entries[0].payload);
    assert!(payload.contains("too-big"), "{payload}");
}
