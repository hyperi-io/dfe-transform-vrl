// Project:   dfe-transform-vrl
// File:      tests/e2e/kafka.rs
// Purpose:   Kafka end-to-end tests -- real produce/consume through VRL transforms
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka end-to-end tests using real Kafka (docker-local or remote).
//!
//! Drives the pipeline loop ([`pipeline::run_governed_pipeline`]) with a
//! stand-alone [`BatchEngine`] (no byte budget wired, so each block is sent
//! whole) and a [`CancellationToken`] for shutdown. The source's offsets are
//! committed only once the sink has delivered the block.
//!
//! Run explicitly: `TEST_MODE=docker cargo nextest run -- --ignored`

#![expect(
    clippy::significant_drop_tightening,
    reason = "stop() takes each run at the end, which the lint does not see"
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dfe_transform_vrl::config::Config;
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::metrics::TransformMetrics;
use dfe_transform_vrl::pipeline;
use scalo::deployment::test_support::shared_service::docker;
use scalo::transport::kafka::{KafkaAdmin, KafkaConfig, KafkaProfile, KafkaTransport};
use scalo::transport::{TransportBase, TransportReceiver, TransportSender};
use scalo::worker::engine::BatchProcessingConfig;
use scalo::worker::{AdaptiveWorkerPool, BatchEngine, WorkerPoolConfig};
use tokio_util::sync::CancellationToken;

use super::common::dlq::dlq_entries;
use super::common::{self, KafkaTestConfig, ensure_kafka_or_skip};

/// The topic an unconfigured deployment dead-letters to.
const DLQ_TOPIC: &str = "dfe_transform_dlq";

/// How long a round trip gets to put every expected record on the sink topic,
/// consumer group join included.
const ROUND_TRIP_TIMEOUT: Duration = Duration::from_secs(60);

fn consumer_kafka_config(kf: &KafkaTestConfig, topics: &[String], group_id: &str) -> KafkaConfig {
    let mut config = KafkaConfig {
        profile: KafkaProfile::DevTest,
        brokers: kf.brokers.split(',').map(String::from).collect(),
        group: group_id.to_string(),
        client_id: "dfe-transform-vrl-test-consumer".to_string(),
        topics: topics.to_vec(),
        auto_offset_reset: "earliest".to_string(),
        ..KafkaConfig::devtest()
    };
    apply_sasl(&mut config, kf);
    config
}

fn producer_kafka_config(kf: &KafkaTestConfig, topic: &str) -> KafkaConfig {
    let mut config = KafkaConfig {
        profile: KafkaProfile::DevTest,
        brokers: kf.brokers.split(',').map(String::from).collect(),
        group: format!("dfe-test-producer-{topic}"),
        client_id: "dfe-transform-vrl-test-producer".to_string(),
        topics: vec![topic.to_string()],
        ..KafkaConfig::devtest()
    };
    apply_sasl(&mut config, kf);
    config
}

fn apply_sasl(config: &mut KafkaConfig, kf: &KafkaTestConfig) {
    config.security_protocol = kf.security_protocol.clone();
    if kf.has_sasl() {
        config.sasl_mechanism = kf.sasl_mechanism.clone();
        config.sasl_username = kf.sasl_user.clone();
        config.sasl_password = kf.sasl_password.clone().map(scalo::SensitiveString::from);
    }
}

/// A stand-alone batch engine with no byte budget wired, so the pipeline loop
/// sends each block whole.
///
/// Pool built with an EXPLICIT 1-thread config (valid on any core count). The
/// `BatchEngine::new` default derives bounds from `available_parallelism` and
/// panics on a 1-core CI sandbox.
fn default_engine() -> Arc<BatchEngine> {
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

/// Read `topic` from the start until `want` records have arrived or `timeout`
/// passes.
async fn read_topic(
    kf: &KafkaTestConfig,
    topic: &str,
    want: usize,
    timeout: Duration,
) -> Vec<Bytes> {
    let verify_config =
        consumer_kafka_config(kf, &[topic.to_string()], &common::test_topic("verify-cg"));
    let verifier = KafkaTransport::new(&verify_config).await.unwrap();
    let mut payloads = Vec::new();
    let deadline = Instant::now() + timeout;
    while payloads.len() < want && Instant::now() < deadline {
        if let Ok(Ok(batch)) =
            tokio::time::timeout(Duration::from_secs(5), verifier.recv(want)).await
        {
            payloads.extend(batch.records.into_iter().map(|r| r.payload));
        }
    }
    let _ = verifier.close().await;
    payloads
}

/// Read `topic` from the start until `done` holds of what arrived or
/// [`ROUND_TRIP_TIMEOUT`] passes, then once more so a record past it shows.
async fn read_until(
    kf: &KafkaTestConfig,
    topic: &str,
    done: impl Fn(&[Bytes]) -> bool,
) -> Vec<Bytes> {
    let verify_config =
        consumer_kafka_config(kf, &[topic.to_string()], &common::test_topic("verify-cg"));
    let verifier = KafkaTransport::new(&verify_config).await.unwrap();
    let mut payloads = Vec::new();
    let deadline = Instant::now() + ROUND_TRIP_TIMEOUT;
    let mut last = false;
    while !last && Instant::now() < deadline {
        last = done(&payloads);
        if let Ok(Ok(batch)) =
            tokio::time::timeout(Duration::from_secs(5), verifier.recv(1_000)).await
        {
            payloads.extend(batch.records.into_iter().map(|r| r.payload));
        }
    }
    let _ = verifier.close().await;
    payloads
}

/// The dead letters among `records` for `source`.
fn dead_from(records: &[Bytes], source: &str) -> Vec<scalo::dlq::DlqEntry> {
    records
        .iter()
        .map(|record| serde_json::from_slice::<scalo::dlq::DlqEntry>(record).unwrap())
        .filter(|entry| entry.destination.as_deref() == Some(source))
        .collect()
}

/// Seed `inputs` onto a fresh source topic, run the pipeline over it with the
/// VRL program `vrl`, and return what reached the sink topic once `want`
/// records have, or [`ROUND_TRIP_TIMEOUT`] passes.
async fn round_trip(
    kf: &KafkaTestConfig,
    name: &str,
    inputs: Vec<Vec<u8>>,
    vrl: &str,
    want: usize,
) -> Vec<Bytes> {
    let source_topic = common::test_topic(&format!("{name}-src"));
    let sink_topic = common::test_topic(&format!("{name}-sink"));
    let group = common::test_topic(&format!("{name}-cg"));

    // Both topics exist before anything reads them: a consumer subscribed to a
    // missing topic fails its first poll.
    KafkaAdmin::new(&consumer_kafka_config(
        kf,
        std::slice::from_ref(&source_topic),
        &format!("{name}-admin"),
    ))
    .unwrap()
    .create_topics(&[(&source_topic, 1, 1), (&sink_topic, 1, 1)])
    .await
    .unwrap();

    let seed_producer = KafkaTransport::new(&producer_kafka_config(kf, &source_topic))
        .await
        .unwrap();
    for payload in inputs {
        // `send`'s first argument is the destination topic, not a key.
        let seeded = seed_producer
            .send(&source_topic, Bytes::from(payload))
            .await;
        assert!(seeded.is_ok(), "seeding {source_topic} failed: {seeded:?}");
    }
    let _ = seed_producer.close().await;

    let consumer = KafkaTransport::new(&consumer_kafka_config(kf, &[source_topic], &group))
        .await
        .unwrap();
    let producer = KafkaTransport::new(&producer_kafka_config(kf, &sink_topic))
        .await
        .unwrap();
    let program = Arc::new(compile_vrl(vrl, None).unwrap().program);
    let ready = Arc::new(AtomicBool::new(false));
    let shutdown = CancellationToken::new();

    let handle = tokio::spawn({
        let ready = Arc::clone(&ready);
        let shutdown = shutdown.clone();
        let sink_topic = sink_topic.clone();
        async move {
            pipeline::run_governed_pipeline(
                &default_engine(),
                &consumer,
                &producer,
                program,
                &Arc::new(TransformMetrics::default()),
                ready,
                shutdown,
                None,
                sink_topic,
            )
            .await
        }
    });

    let received = read_topic(kf, &sink_topic, want, ROUND_TRIP_TIMEOUT).await;

    assert!(
        ready.load(Ordering::Acquire),
        "the pipeline must still be running and ready"
    );
    shutdown.cancel();
    let result = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.is_ok(),
        "pipeline should shut down cleanly: {result:?}"
    );
    received
}

#[tokio::test]
#[ignore = "requires a live Kafka broker or Docker. \
    Run explicitly with `cargo nextest run -- --ignored`. \
    The broker it reaches can be one somebody else owns."]
async fn test_produce_consume_json_transform() {
    let env = ensure_kafka_or_skip!("produce-consume-json-transform");
    let kf = env.config();

    let inputs = (0..5)
        .map(|i| {
            serde_json::to_vec(&serde_json::json!({
                "seq": i,
                "message": format!("event-{i}"),
                "level": "info"
            }))
            .unwrap()
        })
        .collect();
    let received = round_trip(
        kf,
        "json",
        inputs,
        ".transformed = true\n.level = upcase!(.level)",
        5,
    )
    .await;

    assert_eq!(received.len(), 5, "every seeded event reaches the sink");
    for payload in &received {
        let value: serde_json::Value = serde_json::from_slice(payload).unwrap();
        assert_eq!(value["transformed"], true);
        assert_eq!(value["level"], "INFO");
    }
}

#[tokio::test]
#[ignore = "requires a live Kafka broker or Docker. \
    Run explicitly with `cargo nextest run -- --ignored`. \
    The broker it reaches can be one somebody else owns."]
async fn test_vrl_abort_drops_events() {
    let env = ensure_kafka_or_skip!("vrl-abort-drops-events");
    let kf = env.config();

    let inputs = (0..4)
        .map(|i| {
            serde_json::to_vec(&serde_json::json!({
                "seq": i,
                "keep": i % 2 == 0
            }))
            .unwrap()
        })
        .collect();
    // `!.keep` does not compile: a path resolves to `any`, and VRL refuses to
    // negate a non-boolean. Comparing against `true` carries the same intent
    // (drop anything not explicitly kept) for any incoming type.
    let received = round_trip(kf, "abort", inputs, "if .keep != true { abort }", 2).await;

    assert_eq!(
        received.len(),
        2,
        "only keep=true events should pass through"
    );
    for payload in &received {
        let value: serde_json::Value = serde_json::from_slice(payload).unwrap();
        assert_eq!(value["keep"], true);
    }
}

// ---- dead letters ----

/// Aborts on `drop`, and fails on an `n` that is not a number.
const FAILING_PROGRAM: &str = r"
if .drop == true { abort }
.n = to_int!(.n)
";

/// The deployment the DLQ is built from: both stages on `kf`'s broker, and the
/// file fallback under `dir`.
fn dlq_deployment(kf: &KafkaTestConfig, dir: &std::path::Path) -> Config {
    let mut config = Config::default();
    config.sink.brokers = kf.brokers.split(',').map(String::from).collect();
    config.sink.allow_insecure_transport = true;
    config.dlq.file.path = dir.to_path_buf();
    config
}

/// The transform over a fresh one-partition source, with the DLQ `config` names.
struct DlqRun {
    source: String,
    sink: String,
    group: String,
    admin: KafkaAdmin,
    producer: KafkaTransport,
    produced: i64,
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<dfe_transform_vrl::Result<()>>,
    dlq: scalo::dlq::Dlq,
}

impl DlqRun {
    /// Seed `inputs`, then start the transform over them. `sink_limit` is the
    /// broker's container and the largest batch the sink topic takes.
    async fn start(
        kf: &KafkaTestConfig,
        name: &str,
        inputs: &[&str],
        config: &Config,
        sink_limit: Option<(&str, usize)>,
    ) -> Self {
        let source = common::test_topic(&format!("{name}-src"));
        let sink = common::test_topic(&format!("{name}-sink"));
        let group = common::test_topic(&format!("{name}-cg"));
        let topics = std::slice::from_ref(&source);
        let admin =
            KafkaAdmin::new(&consumer_kafka_config(kf, topics, &format!("{name}-admin"))).unwrap();
        admin
            .create_topics(&[(&source, 1, 1), (&sink, 1, 1)])
            .await
            .unwrap();
        if let Some((container, bytes)) = sink_limit {
            limit_batches(container, &sink, bytes);
        }
        let producer = KafkaTransport::new(&producer_kafka_config(kf, &source))
            .await
            .unwrap();
        let consumer = KafkaTransport::new(&consumer_kafka_config(kf, topics, &group))
            .await
            .unwrap();
        let sender = KafkaTransport::new(&producer_kafka_config(kf, &sink))
            .await
            .unwrap();

        let engine = default_engine();
        let dlq = pipeline::with_dead_letter_queue(&engine, config)
            .await
            .unwrap();
        let shutdown = CancellationToken::new();

        let mut run = Self {
            source,
            sink: sink.clone(),
            group,
            admin,
            producer,
            produced: 0,
            shutdown: shutdown.clone(),
            task: tokio::spawn(async { Ok(()) }),
            dlq,
        };
        for input in inputs {
            run.seed(input).await;
        }
        let program = Arc::new(compile_vrl(FAILING_PROGRAM, None).unwrap().program);
        run.task = tokio::spawn(async move {
            pipeline::run_governed_pipeline(
                &engine,
                &consumer,
                &sender,
                program,
                &Arc::new(TransformMetrics::default()),
                Arc::new(AtomicBool::new(false)),
                shutdown,
                None,
                sink,
            )
            .await
        });
        run
    }

    async fn seed(&mut self, input: &str) {
        let sent = self
            .producer
            .send(&self.source, Bytes::copy_from_slice(input.as_bytes()))
            .await;
        assert!(sent.is_ok(), "seeding {input} failed: {sent:?}");
        self.produced += 1;
    }

    /// The offset the transform's group has committed on the source, or `None`
    /// while a freshly started broker has no coordinator for the group.
    async fn committed(&self) -> Option<i64> {
        let lag = self
            .admin
            .get_consumer_lag(&self.group, &self.source)
            .await
            .ok()?;
        Some(self.produced - lag[&0])
    }

    async fn wait_committed(&self, want: i64) {
        let deadline = Instant::now() + ROUND_TRIP_TIMEOUT;
        while self.committed().await.is_none_or(|at| at < want) {
            assert!(
                Instant::now() < deadline,
                "the source offset never reached {want}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(30), self.task)
            .await
            .expect("the transform stops within 30s of shutdown")
            .expect("the transform task joins")
            .expect("the transform stops cleanly");
        self.dlq.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_record_that_fails_its_transform_is_dead_lettered_and_its_offset_committed() {
    let Some(env) = common::KafkaTestEnv::hermetic("dlq-reasons").await else {
        common::require_service_in_ci("Kafka", "no Docker to start a broker container");
        return;
    };
    let kf = env.config();
    let dlq_dir = tempfile::tempdir().unwrap();
    let good = r#"{"n":"1"}"#;
    let vrl_error = r#"{"n":"x"}"#;
    let not_json = "{oops";
    let abort = r#"{"drop":true}"#;
    // Past what Kafka is given of a dead letter.
    let long = "{".repeat(600 * 1024);
    // Created up front, as a deployment does, so the first write is not refused.
    KafkaAdmin::new(&consumer_kafka_config(
        kf,
        &[DLQ_TOPIC.to_string()],
        "dlq-reasons-setup",
    ))
    .unwrap()
    .create_topics(&[(DLQ_TOPIC, 1, 1)])
    .await
    .unwrap();
    let config = dlq_deployment(kf, dlq_dir.path());
    let run = DlqRun::start(
        kf,
        "dlq-reasons",
        &[good, vrl_error, not_json, abort, &long],
        &config,
        None,
    )
    .await;

    run.wait_committed(5).await;
    // Other tests share the broker and the topic, so only this source's entries count.
    let want = [
        (vrl_error, "VRL runtime error"),
        (not_json, "payload is not JSON"),
    ];
    let records = read_until(kf, DLQ_TOPIC, |records| {
        let held = dead_from(records, &run.source);
        want.iter()
            .all(|(input, _)| held.iter().any(|e| e.payload == input.as_bytes()))
            && held.iter().any(|e| e.truncated)
    })
    .await;
    let (cut, whole): (Vec<_>, Vec<_>) = dead_from(&records, &run.source)
        .into_iter()
        .partition(|entry| entry.truncated);
    // Delivery is at least once, so an entry can be there twice.
    let held: BTreeSet<(&[u8], &str)> = whole
        .iter()
        .map(|e| (e.payload.as_slice(), e.reason.as_str()))
        .collect();
    for (input, why) in want {
        assert!(
            held.iter()
                .any(|(payload, reason)| *payload == input.as_bytes() && reason.contains(why)),
            "{input} is not dead-lettered with {why}: {held:?}"
        );
    }
    assert!(
        held.iter()
            .all(|(payload, _)| want.iter().any(|(input, _)| *payload == input.as_bytes())),
        "the abort is no dead letter: {held:?}"
    );
    assert!(
        !cut.is_empty(),
        "the topic holds no copy of the long record"
    );
    for entry in &cut {
        assert_eq!(entry.original_bytes, Some(long.len()));
        assert!(entry.payload.len() < long.len());
        assert!(long.as_bytes().starts_with(&entry.payload));
    }

    let delivered: BTreeSet<Bytes> = read_until(kf, &run.sink, |records| !records.is_empty())
        .await
        .into_iter()
        .collect();
    assert_eq!(
        delivered,
        BTreeSet::from([Bytes::from_static(br#"{"n":1}"#)])
    );
    let filed = dlq_entries(dlq_dir.path());
    assert!(
        !filed.is_empty()
            && filed
                .iter()
                .all(|e| e.payload == long.as_bytes() && !e.truncated),
        "the files hold the long record whole and nothing the topic took: {}",
        filed.len()
    );
    run.stop().await;
}

/// Make the broker in `container` refuse a batch over `bytes` written to `topic`.
fn limit_batches(container: &str, topic: &str, bytes: usize) {
    let out = docker(&[
        "exec",
        container,
        "/opt/kafka/bin/kafka-configs.sh",
        "--bootstrap-server",
        "localhost:9093",
        "--alter",
        "--entity-type",
        "topics",
        "--entity-name",
        topic,
        "--add-config",
        &format!("max.message.bytes={bytes}"),
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn a_dead_letter_the_topic_refuses_lands_in_the_files_before_its_offset_is_committed() {
    let Some(env) = common::KafkaTestEnv::hermetic("dlq-refusing").await else {
        common::require_service_in_ci("Kafka", "no Docker to start a broker container");
        return;
    };
    let kf = env.config();
    let topic = common::test_topic("dlq-refusing-dlq");
    KafkaAdmin::new(&consumer_kafka_config(
        kf,
        std::slice::from_ref(&topic),
        "dlq-refusing-setup",
    ))
    .unwrap()
    .create_topics(&[(&topic, 1, 1)])
    .await
    .unwrap();
    limit_batches(env.container_name().unwrap(), &topic, 1);

    let root = tempfile::tempdir().unwrap();
    let dlq_dir = root.path().join("dlq");
    let mut config = dlq_deployment(kf, &dlq_dir);
    config.dlq.kafka.common_topic = Some(topic);
    let mut run = DlqRun::start(kf, "dlq-refusing", &["{first"], &config, None).await;
    run.wait_committed(1).await;
    let entries = dlq_entries(&dlq_dir);
    assert!(
        entries.iter().any(|e| e.payload == b"{first"),
        "what the topic refuses lands in the files: {entries:?}"
    );

    // With the directory gone too, neither backend holds the record.
    std::fs::remove_dir_all(&dlq_dir).unwrap();
    run.seed("{oops").await;
    run.seed(r#"{"n":"3"}"#).await;
    let watched = Instant::now() + Duration::from_secs(5);
    let mut reads = 0;
    while Instant::now() < watched {
        if let Some(committed) = run.committed().await {
            assert_eq!(
                committed, 1,
                "committed past a record the DLQ does not hold"
            );
            reads += 1;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(reads > 0, "the broker never answered an offset read");

    std::fs::create_dir_all(dlq_dir.join("dfe-transform-vrl")).unwrap();
    run.wait_committed(3).await;
    let entries = dlq_entries(&dlq_dir);
    assert!(
        entries.iter().any(|e| e.payload == b"{oops"),
        "the held record must land once the DLQ takes writes: {entries:?}"
    );
    let delivered = read_topic(kf, &run.sink, 1, Duration::from_secs(10)).await;
    assert_eq!(delivered, [Bytes::from_static(br#"{"n":3}"#)]);
    run.stop().await;
}

#[tokio::test]
async fn a_record_the_sink_topic_refuses_is_dead_lettered_and_its_neighbours_delivered() {
    let Some(env) = common::KafkaTestEnv::hermetic("sink-refusing").await else {
        common::require_service_in_ci("Kafka", "no Docker to start a broker container");
        return;
    };
    let kf = env.config();
    let dead = common::test_topic("sink-refusing-dlq");
    KafkaAdmin::new(&consumer_kafka_config(
        kf,
        std::slice::from_ref(&dead),
        "sink-refusing-setup",
    ))
    .unwrap()
    .create_topics(&[(&dead, 1, 1)])
    .await
    .unwrap();
    let dlq_dir = tempfile::tempdir().unwrap();
    let mut config = dlq_deployment(kf, dlq_dir.path());
    config.dlq.kafka.common_topic = Some(dead.clone());

    // Hex of hashes, so compression can't bring it back under the limit.
    let hashes: Vec<String> = (0..12_500u64)
        .map(|i| format!("{:016x}", hash_of(i)))
        .collect();
    let pad = hashes.concat();
    let records: Vec<String> = (0..20)
        .map(|n| {
            if n == 7 {
                format!(r#"{{"n":"{n}","pad":"{pad}"}}"#)
            } else {
                format!(r#"{{"n":"{n}"}}"#)
            }
        })
        .collect();
    // Seeded before the transform reads, so the refused record shares a block.
    let inputs: Vec<&str> = records.iter().map(String::as_str).collect();
    let run = DlqRun::start(
        kf,
        "sink-refusing",
        &inputs,
        &config,
        Some((env.container_name().unwrap(), 64 * 1024)),
    )
    .await;

    run.wait_committed(20).await;
    let entries = read_until(kf, &dead, |records| !records.is_empty()).await;
    assert!(!entries.is_empty(), "the refused record is no dead letter");
    for entry in &entries {
        let entry: scalo::dlq::DlqEntry = serde_json::from_slice(entry).unwrap();
        assert!(
            entry.payload.starts_with(br#"{"n":7,"#),
            "{}: {}",
            entry.reason,
            entry.payload[..entry.payload.len().min(80)].escape_ascii()
        );
        assert_eq!(entry.reason, "the sink transport dead-lettered the record");
    }
    let want: BTreeSet<Bytes> = (0..20)
        .filter(|n| *n != 7)
        .map(|n| Bytes::from(format!(r#"{{"n":{n}}}"#)))
        .collect();
    // A record sent beside the refused one can arrive twice.
    let delivered: BTreeSet<Bytes> = read_until(kf, &run.sink, |records| {
        want.iter().all(|w| records.contains(w))
    })
    .await
    .into_iter()
    .collect();
    assert_eq!(delivered, want);
    run.stop().await;
}

fn hash_of(n: u64) -> u64 {
    use std::hash::{DefaultHasher, Hash as _, Hasher as _};
    let mut hasher = DefaultHasher::new();
    n.hash(&mut hasher);
    hasher.finish()
}
