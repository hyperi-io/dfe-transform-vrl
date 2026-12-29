// Project:   dfe-transform-vrl
// File:      tests/integration/direct_transport.rs
// Purpose:   Push listener in, gRPC sink out, with no broker in the path
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The transform on the direct transport.
//!
//! A batch pushed at the transform's Push listener comes out of its gRPC sink
//! transformed, with no Kafka anywhere. The downstream listener stands in for
//! the loader. Its sender is answered only once the downstream has confirmed
//! delivery, and a downstream refusal reaches it as `UNAVAILABLE`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dfe_transform_vrl::config::{Config, Transport};
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::metrics::TransformMetrics;
use dfe_transform_vrl::pipeline::{self, run_governed_pipeline};
use scalo::SelfRegulationConfig;
use scalo::SelfRegulationGovernor;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::transport::grpc::proto::transport_client::TransportClient;
use scalo::transport::grpc::proto::{Format, PushRequest};
use scalo::transport::grpc::{GrpcConfig, GrpcToken, GrpcTransport};
use scalo::transport::{AnySender, DeliveryStatus, SendResult, TransportReceiver, TransportSender};
use scalo::worker::engine::BatchProcessingConfig;
use scalo::worker::{AdaptiveWorkerPool, BatchEngine, WorkerPoolConfig};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::dlq::dlq_entries;
use crate::filebeat_cases as fb;
use crate::offline::binary;
use crate::ports;

/// Poll until the port accepts a TCP connection, or fail after 15s.
async fn wait_for_port(port: u16) {
    let addr = format!("127.0.0.1:{port}");
    for _ in 0..300 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("nothing listening on 127.0.0.1:{port} within 15s");
}

/// Start a scalo Push listener, armed or not, and return its endpoint plus the
/// transport.
async fn start_listener(armed: bool) -> (String, GrpcTransport) {
    // The port is free when picked but can be taken before the bind lands under
    // parallel CI load, so retry on a fresh one.
    let mut last_err = String::new();
    for _ in 0..20 {
        let port = ports::free_port();
        let config = GrpcConfig::server(&format!("127.0.0.1:{port}"));
        match GrpcTransport::builder(&config).armed(armed).start().await {
            Ok(transport) => {
                wait_for_port(port).await;
                return (format!("http://127.0.0.1:{port}"), transport);
            }
            Err(e) => {
                last_err = e.to_string();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    panic!("listener failed to start after 20 attempts: {last_err}");
}

/// Start the transform's own Push listener the way `pipeline::run` does, with
/// no pipeline reading it, and return its endpoint plus the transport.
async fn start_transform_listener(
    governor: Option<&SelfRegulationGovernor>,
    memory_guard: &Arc<MemoryGuard>,
) -> (String, GrpcTransport) {
    let mut last_err = String::new();
    for _ in 0..20 {
        let port = ports::free_port();
        let mut config = Config::default();
        config.source.transport = Transport::Direct;
        config.source.listen = format!("127.0.0.1:{port}");
        match pipeline::start_push_listener(&config, governor, memory_guard).await {
            Ok(transport) => {
                wait_for_port(port).await;
                return (format!("http://127.0.0.1:{port}"), transport);
            }
            Err(e) => last_err = e.to_string(),
        }
    }
    panic!("Push listener failed to start after 20 attempts: {last_err}");
}

/// Push one record with a raw client under `deadline`, returning the status
/// and how long the answer took.
async fn raw_push(
    endpoint: String,
    id: &str,
    deadline: Duration,
) -> (Result<(), tonic::Status>, Duration) {
    let mut client = TransportClient::connect(endpoint)
        .await
        .expect("push client");
    let mut request = tonic::Request::new(PushRequest {
        payload: Bytes::from(format!(r#"{{"id":"{id}"}}"#)),
        format: Format::Json.into(),
        metadata: HashMap::new(),
    });
    request.set_timeout(deadline);
    let pushed_at = Instant::now();
    let answer = client.push(request).await.map(|_| ());
    (answer, pushed_at.elapsed())
}

/// A stand-alone batch engine with an explicit 1-thread pool, valid on any
/// core count.
fn engine() -> Arc<BatchEngine> {
    let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
        min_threads: 1,
        max_threads: 1,
        ..Default::default()
    }));
    Arc::new(BatchEngine::with_pool(
        pool,
        BatchProcessingConfig::default(),
    ))
}

/// The transform on the direct transport both ways, wired as `pipeline::run`
/// wires it: the Push listener from `start_push_listener` and the sink from
/// `build_sender`. Returns its Push endpoint, the token that stops it, and its
/// task.
async fn start_transform(
    loader_endpoint: &str,
) -> (
    String,
    CancellationToken,
    JoinHandle<dfe_transform_vrl::Result<()>>,
) {
    let memory_guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
    let (endpoint, listener) = start_transform_listener(None, &memory_guard).await;
    let mut config = Config::default();
    config.sink.transport = Transport::Direct;
    config.sink.endpoint = loader_endpoint.to_string();
    let sender = pipeline::build_sender(&config).await.expect("gRPC sink");

    let program = Arc::new(
        compile_vrl(".transformed = true", None)
            .expect("VRL compile")
            .program,
    );
    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            run_governed_pipeline(
                &engine(),
                &listener,
                &sender,
                program,
                &Arc::new(TransformMetrics::default()),
                Arc::new(AtomicBool::new(false)),
                shutdown,
                None,
                "orders_load".to_string(),
            )
            .await
        }
    });
    (endpoint, shutdown, task)
}

/// Take what reaches the downstream listener until `want` records have, or
/// `timeout` passes, keeping the tokens it would release them with.
async fn take_from(
    loader: &GrpcTransport,
    want: usize,
    timeout: Duration,
) -> (Vec<Bytes>, Vec<GrpcToken>) {
    let mut payloads = Vec::new();
    let mut tokens = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while payloads.len() < want && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = loader.recv(10).await {
            payloads.extend(batch.records.into_iter().map(|r| r.payload));
            tokens.extend(batch.commit_tokens);
        }
    }
    (payloads, tokens)
}

#[tokio::test]
async fn a_batch_pushed_over_grpc_comes_out_the_grpc_sink_transformed() {
    // The downstream stage (the loader, on a real deployment).
    let (loader_endpoint, loader) = start_listener(false).await;

    // The transform's own Push listener, and a client that pushes into it.
    let (transform_endpoint, transform_listener) = start_listener(false).await;
    let pusher = GrpcTransport::new(&GrpcConfig::client(&transform_endpoint))
        .await
        .expect("push client");

    let sink = AnySender::Grpc(
        GrpcTransport::new(&GrpcConfig::client(&loader_endpoint))
            .await
            .expect("sink client"),
    );

    let program = Arc::new(
        compile_vrl(
            ".level = upcase!(string!(.level)); .transformed = true",
            None,
        )
        .expect("VRL compile")
        .program,
    );
    let shutdown = CancellationToken::new();

    let pipeline_shutdown = shutdown.clone();
    let pipeline = tokio::spawn(async move {
        run_governed_pipeline(
            &engine(),
            &transform_listener,
            &sink,
            program,
            &Arc::new(TransformMetrics::default()),
            Arc::new(AtomicBool::new(false)),
            pipeline_shutdown,
            None,
            "orders_load".to_string(),
        )
        .await
    });

    for id in 0..3 {
        let result = pusher
            .send(
                "orders_land",
                Bytes::from(format!(r#"{{"id":"e{id}","level":"info"}}"#)),
            )
            .await;
        assert!(result.is_ok(), "push {id} failed: {result:?}");
    }
    drop(pusher);

    // Collect what reached the downstream listener.
    let (received, _) = take_from(&loader, 3, Duration::from_secs(10)).await;

    shutdown.cancel();
    let _ = pipeline.await.expect("pipeline task");

    assert_eq!(
        received.len(),
        3,
        "every pushed record must reach the downstream listener"
    );
    for payload in &received {
        let record: serde_json::Value = serde_json::from_slice(payload).expect("valid JSON");
        assert_eq!(record["level"], "INFO", "the VRL program ran");
        assert_eq!(record["transformed"], true);
    }
}

/// Nothing reads the listener, so nothing can release the push: a listener
/// built armed holds it to its hold budget, where an unarmed one would have
/// answered it OK on arrival with no loop to deliver it.
#[tokio::test]
async fn the_push_listener_holds_from_its_first_push() {
    let memory_guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
    let (endpoint, listener) = start_transform_listener(None, &memory_guard).await;

    // A 3 s deadline leaves the listener a 2 s hold.
    let (answer, took) = raw_push(endpoint, "unread", Duration::from_secs(3)).await;
    let status = answer.expect_err("a push nothing released must not be answered OK");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(
        status.metadata().get("scalo-hold-expired").is_some(),
        "the push must have been held to its budget: {status:?}"
    );
    assert!(
        took >= Duration::from_secs(1),
        "answered after only {took:?}"
    );

    let queued = listener.recv(10).await.expect("recv");
    assert_eq!(
        queued.records.len(),
        1,
        "the held push stays queued, for the retry to duplicate rather than lose"
    );
}

/// Under memory pressure the listener refuses a push at the door rather than
/// queueing it.
#[tokio::test]
async fn the_push_listener_refuses_while_the_governor_holds() {
    let memory_guard = Arc::new(MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: 1024 * 1024,
            ..Default::default()
        },
        UsageSource::Reservations,
    ));
    let governor = SelfRegulationConfig::default()
        .build(Arc::clone(&memory_guard))
        .expect("self-regulation is on by default");
    let (endpoint, listener) = start_transform_listener(Some(&governor), &memory_guard).await;

    memory_guard.add_bytes(1024 * 1024);
    let (answer, took) = raw_push(endpoint, "shed", Duration::from_secs(10)).await;
    let status = answer.expect_err("a push under memory pressure must be refused");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(
        status.metadata().get("scalo-hold-expired").is_none(),
        "refused at admission, not held: {status:?}"
    );
    assert!(took < Duration::from_secs(5), "refused only after {took:?}");

    let queued = listener.recv(10).await.expect("recv");
    assert!(
        queued.records.is_empty(),
        "a refused push must not be queued"
    );
}

#[tokio::test]
async fn a_push_is_answered_only_once_the_downstream_confirms() {
    // Armed, the downstream answers the transform only when the test releases.
    let (loader_endpoint, loader) = start_listener(true).await;
    let (transform_endpoint, shutdown, transform) = start_transform(&loader_endpoint).await;
    let pusher = Arc::new(
        GrpcTransport::new(&GrpcConfig::client(&transform_endpoint))
            .await
            .expect("push client"),
    );

    let push = tokio::spawn({
        let pusher = Arc::clone(&pusher);
        async move {
            let result = pusher
                .send("orders_land", Bytes::from_static(br#"{"id":"held"}"#))
                .await;
            (result, Instant::now())
        }
    });

    let (received, tokens) = take_from(&loader, 1, Duration::from_secs(10)).await;
    assert_eq!(received.len(), 1, "the record must reach the downstream");
    let record: serde_json::Value = serde_json::from_slice(&received[0]).expect("valid JSON");
    assert_eq!(record["transformed"], true, "the VRL program ran");

    // The record is downstream but not yet confirmed there.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !push.is_finished(),
        "the push was answered before the downstream confirmed delivery"
    );

    let confirmed_at = Instant::now();
    loader
        .release(&tokens, DeliveryStatus::Delivered)
        .await
        .expect("release downstream");
    let (result, answered_at) = tokio::time::timeout(Duration::from_secs(5), push)
        .await
        .expect("the push is answered once the downstream confirms")
        .expect("push task");
    assert!(matches!(result, SendResult::Ok), "{result:?}");
    assert!(answered_at >= confirmed_at);

    shutdown.cancel();
    let stopped = transform.await.expect("transform task");
    assert!(stopped.is_ok(), "{stopped:?}");
}

#[tokio::test]
async fn a_downstream_refusal_answers_the_upstream_unavailable() {
    let (loader_endpoint, loader) = start_listener(true).await;
    let (transform_endpoint, shutdown, transform) = start_transform(&loader_endpoint).await;

    // A raw client, because scalo's folds every retryable code into one
    // `SendResult`. Its 4 s deadline gives the transform a hold of 3 s.
    let deadline = Duration::from_secs(4);
    let pushed_at = Instant::now();
    let push = tokio::spawn(raw_push(transform_endpoint, "refused", deadline));

    // The downstream refuses every copy the transform sends it.
    let mut refused = 0_usize;
    while !push.is_finished() && pushed_at.elapsed() < deadline * 2 {
        let (received, tokens) = take_from(&loader, 1, Duration::from_millis(200)).await;
        if !tokens.is_empty() {
            refused += received.len();
            loader
                .release(&tokens, DeliveryStatus::Errored)
                .await
                .expect("refuse downstream");
        }
    }

    let (answer, answered_after) = push.await.expect("push task");
    let status = answer.expect_err("a refused record must not be answered OK");
    assert!(refused > 0, "the record never reached the downstream");
    assert_eq!(
        status.code(),
        tonic::Code::Unavailable,
        "the sender must be told to retry: {status:?}"
    );
    assert!(
        answered_after < deadline,
        "answered after {answered_after:?}, not before the sender's own {deadline:?} deadline"
    );

    shutdown.cancel();
    let stopped = transform.await.expect("transform task");
    assert!(stopped.is_ok(), "{stopped:?}");
}

/// The binary, killed when the test lets go of it, pass or fail.
struct Running {
    child: std::process::Child,
    stderr: Arc<std::sync::Mutex<String>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Start the binary on the direct transport with `transforms` as its
/// `transforms:` section and the downstream at `sink`, and wait until its
/// pipeline is ready.
async fn start_binary(dir: &std::path::Path, transforms: &str, sink: &str) -> (Running, String) {
    // Another process can take the port between the probe and the bind.
    for _ in 0..2 {
        if let Some(started) = try_start_binary(dir, transforms, sink).await {
            return started;
        }
    }
    try_start_binary(dir, transforms, sink)
        .await
        .expect("three ports in a row were taken")
}

/// [`start_binary`] on one port, or `None` when that port was taken.
async fn try_start_binary(
    dir: &std::path::Path,
    transforms: &str,
    sink: &str,
) -> Option<(Running, String)> {
    let port = ports::free_port();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "pipeline:\n  name: panic-probe\n\
             source:\n  transport: direct\n  listen: \"127.0.0.1:{port}\"\n\
             sink:\n  transport: direct\n  endpoint: \"{sink}\"\n\
             dlq:\n  file:\n    path: \"{}\"\n{transforms}",
            dir.join("dlq").display()
        ),
    )
    .unwrap();
    let mut child = binary()
        .current_dir(dir)
        .arg("--config")
        .arg(&config)
        .arg("run")
        .env("METRICS_ADDR", "127.0.0.1:0")
        .env("LOG_LEVEL", "info")
        .env_remove("RUST_LOG")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn the binary");
    // Read stderr to the end, so a full pipe never stalls the binary.
    let stderr = Arc::new(std::sync::Mutex::new(String::new()));
    let pipe = child.stderr.take().expect("stderr is piped");
    std::thread::spawn({
        let stderr = Arc::clone(&stderr);
        move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
                let mut seen = stderr.lock().unwrap();
                seen.push_str(&line);
                seen.push('\n');
            }
        }
    });
    let mut running = Running { child, stderr };

    let deadline = Instant::now() + fb::PIPELINE_READY_TIMEOUT;
    while Instant::now() < deadline {
        if running.stderr.lock().unwrap().contains("pipeline ready") {
            return Some((running, format!("http://127.0.0.1:{port}")));
        }
        if let Ok(Some(status)) = running.child.try_wait() {
            if running
                .stderr
                .lock()
                .unwrap()
                .contains("Address already in use")
            {
                return None;
            }
            panic!(
                "the binary exited before its pipeline was ready: {status}\n{}",
                running.stderr.lock().unwrap()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "the pipeline was not ready within {:?}\n{}",
        fb::PIPELINE_READY_TIMEOUT,
        running.stderr.lock().unwrap()
    );
}

/// A record that panics vrl fails that record, and the binary keeps
/// transforming. vrl's grok catches onig's panic itself wherever panics unwind, so
/// the IOS case proves the release profile only when the suite runs with
/// `--release`.
#[tokio::test]
async fn a_record_that_panics_vrl_leaves_the_binary_running() {
    let filebeat = fb::repo_path("pipelines/filebeat");
    let ios_conf = serde_json::json!({ "tz_offset": "UTC" });
    let cases = [
        (
            "an IOS line that panics the grok",
            format!(
                "transforms:\n  files: [\"{}\"]\n\
                 enrichment_tables:\n  - name: timezones\n    path: \"{}\"\n    \
                 key_columns: [abbreviation]\n",
                filebeat.join("filebeat.vrl").display(),
                filebeat.join("timezones.csv").display()
            ),
            fb::input_event(&fb::ios_grok_panic_line(), Some(&ios_conf)),
            fb::input_event(
                "Feb  8 04:00:47.272: %SEC-6-IPACCESSLOGRP: list 177 denied igmp \
                 192.168.100.197 -> 224.0.0.22, 1 packet",
                Some(&ios_conf),
            ),
            false,
        ),
        (
            "a string repeated more times than memory can hold",
            "transforms:\n  dir: \"./vrl\"\n".to_string(),
            serde_json::json!({ "count": i64::MAX }),
            serde_json::json!({ "count": 1 }),
            true,
        ),
    ];
    // The last field: the runner catches the panic, where grok catches its own.
    for (case, transforms, mut poison, mut next, runner_catches) in cases {
        // The filebeat program keeps a root field, so `id` marks each record.
        poison["id"] = "poison".into();
        next["id"] = "next".into();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("vrl")).unwrap();
        std::fs::write(
            dir.path().join("vrl/100_repeat.vrl"),
            ".out = \"xx\" * int!(.count)\n",
        )
        .unwrap();
        let (loader_endpoint, loader) = start_listener(false).await;
        let (mut running, endpoint) = start_binary(dir.path(), &transforms, &loader_endpoint).await;
        let pusher = GrpcTransport::new(&GrpcConfig::client(&endpoint))
            .await
            .expect("push client");

        let failing = [poison.to_string(), "{oops".to_string()];
        for record in &failing {
            let answer = pusher.send("in", Bytes::from(record.clone())).await;
            assert!(
                matches!(answer, SendResult::Ok),
                "{case}: {record}: {answer:?}"
            );
        }
        let held: Vec<String> = dlq_entries(&dir.path().join("dlq"))
            .iter()
            .map(|entry| String::from_utf8_lossy(&entry.payload).into_owned())
            .collect();
        assert_eq!(
            held, failing,
            "{case}: a failed record is in the files before its sender is answered"
        );
        let sent = pusher.send("in", Bytes::from(next.to_string())).await;
        drop(pusher);
        let (received, _) = take_from(&loader, 1, Duration::from_secs(30)).await;

        // The warning is written after the panic hook runs, so once it is read
        // anything the hook wrote has been read too.
        let warned = "the VRL program panicked on a record";
        let deadline = Instant::now() + Duration::from_secs(10);
        while runner_catches
            && Instant::now() < deadline
            && !running.stderr.lock().unwrap().contains(warned)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let exited = running.child.try_wait().ok().flatten();
        let stderr = running.stderr.lock().unwrap().clone();
        assert!(
            exited.is_none(),
            "{case}: the binary exited ({exited:?}) on the record\n{stderr}"
        );
        assert!(
            !runner_catches || stderr.contains(warned),
            "{case}: no warning that the program panicked\n{stderr}"
        );
        assert!(
            !stderr.contains("panicked at"),
            "{case}: the panic hook wrote the caught panic to stderr\n{stderr}"
        );
        assert!(matches!(sent, SendResult::Ok), "{case}: {sent:?}\n{stderr}");
        assert_eq!(
            received.len(),
            1,
            "{case}: nothing reached the sink\n{stderr}"
        );
        let record: serde_json::Value = serde_json::from_slice(&received[0]).expect("valid JSON");
        assert_eq!(
            record["id"], "next",
            "{case}: the first record out must be the one after the panic: {record}"
        );

        // With nowhere to put a dead letter, its sender is not told it is safe.
        let dlq = dir.path().join("dlq");
        std::fs::remove_dir_all(&dlq).unwrap();
        std::fs::write(&dlq, b"a file, so no dead letter can be written").unwrap();
        let pusher = GrpcTransport::new(&GrpcConfig::client(&endpoint))
            .await
            .expect("push client");
        let refused = pusher.send("in", Bytes::from_static(b"{lost")).await;
        drop(pusher);
        assert!(!matches!(refused, SendResult::Ok), "{case}: {refused:?}");
    }
}

#[tokio::test]
async fn the_limit_scale_reaches_a_record_pushed_at_the_binary() {
    // Past the 750,000 values a record may hold at a scale of 1.
    let record = format!(r#"{{"v":[{}0]}}"#, "0,".repeat(750_000));
    for (scale, delivered) in [(1, 0), (2, 1)] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("vrl")).unwrap();
        // `chunks` takes 1 MiB at a scale of 1, and this text is longer.
        let program = ".seen = length(chunks(encode_json(.v), chunk_size: 1048576))\n";
        std::fs::write(dir.path().join("vrl/100_mark.vrl"), program).unwrap();
        let (loader_endpoint, loader) = start_listener(false).await;
        let transforms = format!("transforms:\n  dir: \"./vrl\"\nvrl:\n  limit_scale: {scale}\n");
        let (_running, endpoint) = start_binary(dir.path(), &transforms, &loader_endpoint).await;
        let pusher = GrpcTransport::new(&GrpcConfig::client(&endpoint))
            .await
            .expect("push client");

        let answer = pusher.send("in", Bytes::from(record.clone())).await;
        drop(pusher);
        assert!(
            matches!(answer, SendResult::Ok),
            "scale {scale}: {answer:?}"
        );
        let (received, _) = take_from(&loader, delivered, Duration::from_secs(30)).await;

        assert_eq!(received.len(), delivered, "scale {scale}");
        assert_eq!(
            dlq_entries(&dir.path().join("dlq")).len(),
            1 - delivered,
            "scale {scale}"
        );
    }
}
