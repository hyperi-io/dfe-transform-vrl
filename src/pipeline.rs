// Project:   dfe-transform-vrl
// File:      src/pipeline.rs
// Purpose:   Event processing pipeline -- consume, transform, produce
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Event processing pipeline.
//!
//! The mid-tier transform stage (consume -> VRL transform -> produce ->
//! release) is driven by scalo's `WorkBatch` pipeline loop
//! ([`BatchEngine::pipeline`]). The loop owns `recv -> process -> send ->
//! release` with full self-regulation (inbound gate + AIMD byte-budget
//! streaming), and holds each block's source acknowledgement until the sink
//! has delivered it. This crate supplies only the VRL-specific `process`
//! closure and the produce `sink`.
//!
//! Data flow per block:
//! 1. The loop receives a [`WorkBatch`] of [`Record`]s from the source: the
//!    governed Kafka consumer on the bus transport (intake pauses under memory
//!    pressure -- the member stays in the group, no rebalance), or the Push
//!    listener on the direct transport (pushes are refused `UNAVAILABLE` under
//!    pressure).
//! 2. `process` parses each record's JSON into a VRL `Value`, runs the
//!    compiled VRL program and serialises the result, all on the worker pool.
//!    Short records run in parallel and a long one by itself. A record that is not JSON, that the
//!    program fails on or that cannot be serialised is handed to the loop as a
//!    dead letter, as it arrived, and the loop writes it to the DLQ before
//!    anything else. One the program `abort`s is removed, and its block
//!    releases `Dropped`. The block's `commit_tokens` (the source acks) flow
//!    through untouched, so a fan-in NEVER under-acks the source.
//! 3. The loop sends the whole out-batch via the sender's
//!    [`TransportSender::send_batch`].
//! 4. Only once the send returns `Ok` does the loop release the block's
//!    source: Kafka commits the offsets, the Push listener answers its sender
//!    OK. A failed send leaves it unreleased -- Kafka re-reads the block after
//!    a restart, and a Push sender is answered `UNAVAILABLE` and retries.
//!    Batch-level at-least-once, not per record. With
//!    `source.acknowledgements.enabled: false` the source is released at
//!    receipt instead.
//!
//! Self-regulation is default-ON (opt out via `self_regulation.enabled =
//! false`). The byte-budget lever is wired into the engine by the
//! `ServiceRuntime`; the inbound gate is attached here, to the Kafka consumer
//! via [`SelfRegulationGovernor::attach_kafka_gate`] and to the Push listener
//! through its builder. The OUTBOUND producer drain is NEVER gated -- gating
//! the sink would deadlock the pipeline (scalo `docs/backpressure.md`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use scalo::SelfRegulationGovernor;
use scalo::dlq::{Dlq, DlqConfig};
use scalo::logger::log_sampled;
use scalo::memory::MemoryGuard;
use scalo::scaling::ScalingPressure;
use scalo::transport::filter::FilteredDlqEntry;
use scalo::transport::grpc::{GrpcConfig, GrpcTransport};
use scalo::transport::kafka::{KafkaConfig, KafkaTransport, total_consumer_lag};
use scalo::transport::{
    AnySender, DeliveryStatus, PayloadFormat, PieceFinalizer, Record, RecordMeta, SendResult,
    TransportSender, WorkBatch,
};
use scalo::worker::AdaptiveWorkerPool;
use scalo::worker::BatchEngine;
use scalo::worker::engine::{BlockPieces, EngineError, Refusals};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

/// Cadence for pushing the assigned Kafka lag into the runtime's unified [`ScalingPressure`]
/// (the engine served at `/scaling/pressure` to KEDA). Fresher than the worker
/// pool's own scaling tick so the inbound pressure term never lags the
/// autoscaler poll, and cheap (one `librdkafka` stats read per tick). Mirrors
/// the loader's 5s flush-tick push cadence.
const SCALING_SIGNAL_INTERVAL_SECS: u64 = 5;

/// This stage's depth on the hold ladder: the stage in front is depth 0 and
/// pushes to this one.
const HOLD_DEPTH: usize = 1;

/// This stage's rung of the default hold ladder.
fn hold_rung() -> scalo::transport::hold::Rung {
    let Some(rung) = scalo::transport::hold::HoldLadder::DEFAULT.rung(HOLD_DEPTH) else {
        unreachable!("invariant: the default hold ladder has a rung at depth {HOLD_DEPTH}")
    };
    rung
}

/// Longest a Push is held for delivery, so it is answered before the stage in
/// front gives up.
#[must_use]
pub fn push_max_hold() -> Duration {
    hold_rung().hold
}

/// Send deadline to the next hop -- a Push listener, or a Kafka delivery
/// report while a Push is held: inside [`push_max_hold`], so a slow hop is
/// retried before the hold runs out.
#[must_use]
pub fn next_hop_send_timeout_ms() -> u64 {
    u64::try_from(hold_rung().next_hop_deadline.as_millis()).unwrap_or(u64::MAX)
}

// Per-site log spam guards
static DESER_ERRORS: AtomicU64 = AtomicU64::new(0);
static LIMIT_ERRORS: AtomicU64 = AtomicU64::new(0);
static VRL_ERRORS: AtomicU64 = AtomicU64::new(0);
static SER_ERRORS: AtomicU64 = AtomicU64::new(0);
static FILTERED_BLOCKS: AtomicU64 = AtomicU64::new(0);
use vrl::compiler::Program;
use vrl::value::Value;

/// A record as it arrived, held until its output is built so a failure can dead-letter it.
struct Input {
    index: usize,
    payload: Bytes,
    key: Option<Arc<str>>,
}

/// The most of an error's text a dead letter keeps, in bytes. A VRL error can
/// quote a whole field, which the DLQ's payload cap doesn't count.
const REASON_CAP: usize = 512;

impl Input {
    /// This record as a dead letter, refused for `reason`.
    fn dead_letter(self, mut reason: String) -> FilteredDlqEntry {
        cap_reason(&mut reason);
        FilteredDlqEntry {
            payload: self.payload.into(),
            key: self.key,
            reason,
        }
    }
}

/// Cut `text` to [`REASON_CAP`] and free the rest, since a batch holds it.
fn cap_reason(text: &mut String) {
    text.truncate(text.floor_char_boundary(REASON_CAP));
    text.shrink_to_fit();
}

/// [`run_vrl`], with a failure's message cut as soon as the record has run.
fn run_capped(program: &Program, value: &mut Value) -> crate::Result<Value> {
    run_vrl(program, value).map_err(|mut error| {
        if let crate::Error::VrlRuntime(message) | crate::Error::VrlAbort(message) = &mut error {
            cap_reason(message);
        }
        error
    })
}

/// A payload at least this long runs with no other record of its block, since
/// what one record takes while it runs grows with its payload.
const ALONE_BYTES: usize = 64 << 10;

/// `one` over a block's records, in their order: the short ones on the pool,
/// then each long one by itself.
fn run_block<T: Send>(
    records: Vec<Input>,
    worker_pool: Option<&Arc<AdaptiveWorkerPool>>,
    one: impl Fn(Input) -> T + Send + Sync,
) -> Vec<T> {
    let Some(pool) = worker_pool else {
        return records.into_iter().map(one).collect();
    };
    let is_long = |input: &Input| input.payload.len() >= ALONE_BYTES;
    if !records.iter().any(is_long) {
        return pool.map_owned(records, one);
    }
    let (long, short): (Vec<_>, Vec<_>) = records.into_iter().partition(is_long);
    let indexed = |input: Input| (input.index, one(input));
    let mut outcomes = pool.map_owned(short, indexed);
    for input in long {
        outcomes.extend(pool.map_owned(vec![input], indexed));
    }
    outcomes.sort_unstable_by_key(|(index, _)| *index);
    outcomes.into_iter().map(|(_, outcome)| outcome).collect()
}

/// What became of one record.
enum Outcome {
    Sent(Record),
    Aborted { index: usize, reason: String },
    NotJson(Input, String),
    OverLimit(Input, String),
    Failed(Input, String),
    NotSerialised(Input, String),
}

use crate::config::{Config, SinkConfig};
use crate::engine::bounded::{Scale, json_units};
use crate::engine::runner::run_vrl;
use crate::kafka;
use crate::metrics::TransformMetrics;

/// Run the transform pipeline (production entry point).
///
/// Builds the source -- the governed Kafka consumer (inbound pause-partitions
/// gate attached when self-regulation is on) or the armed Push listener -- and
/// the sink, then hands the `recv -> process -> send -> release` loop to
/// [`BatchEngine::pipeline`].
///
/// # Errors
///
/// Returns an error when the source or sink cannot be built, or the pipeline loop fails.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    config: &Config,
    program: Arc<Program>,
    transform_metrics: Arc<TransformMetrics>,
    ready_flag: Arc<AtomicBool>,
    shutdown: CancellationToken,
    worker_pool: Option<Arc<AdaptiveWorkerPool>>,
    engine: Arc<BatchEngine>,
    governor: Option<SelfRegulationGovernor>,
    scaling: Option<Arc<ScalingPressure>>,
    memory_guard: Arc<MemoryGuard>,
) -> crate::Result<()> {
    info!(
        pipeline = %config.pipeline.name,
        source_transport = ?config.source.transport,
        source_topics = ?config.source.topics,
        sink_transport = ?config.sink.transport,
        sink_topic = %config.sink.topic,
        self_regulation = governor.is_some(),
        "initialising pipeline"
    );

    let transform = Transform {
        program,
        scale: config.vrl.scale(),
    };

    // Sink: the bus producer, or a client to the downstream Push listener.
    // Never gated -- gating the outbound drain deadlocks the pipeline.
    let producer = build_sender(config).await?;

    // The direct transport has no consumer group and no lag, so the Kafka gate
    // and the lag ticker belong to the bus form alone.
    if config.source.transport.is_direct() {
        let listener = start_push_listener(config, governor.as_ref(), &memory_guard).await?;
        info!(listen = %config.source.listen, "Push listener started");
        return run_governed_pipeline(
            &engine,
            &listener,
            &producer,
            transform,
            &transform_metrics,
            ready_flag,
            shutdown,
            worker_pool,
            config.sink.topic.clone(),
        )
        .await;
    }

    let consumer_config = kafka::build_consumer_config(&config.source);

    // Consumer: attach the self-regulation inbound gate so intake pauses the
    // assigned partitions under memory pressure (member stays in the group,
    // consumer lag rises, KEDA scales up). With the governor off the consumer
    // is ungated.
    let consumer = KafkaTransport::receiver(&consumer_config)
        .await
        .map_err(|e| crate::Error::Kafka(format!("failed to create consumer: {e}")))?
        .with_acknowledgements(config.source.acknowledgements);
    let consumer = match governor.as_ref() {
        Some(gov) => gov.attach_kafka_gate(consumer),
        None => consumer,
    };
    // Share the consumer with the scaling-signal ticker (below) without taking
    // it away from the engine's recv loop. `KafkaTransport` is not `Clone`, and
    // every method we use takes `&self`, so an `Arc` serves both readers.
    let consumer = Arc::new(consumer);

    // Per-pod scaling-signal ticker. The batch engine owns the recv loop, so a
    // background task feeds the runtime's shared `ScalingPressure` (served at
    // `/scaling/pressure`) the `kafka_lag` component on a fixed cadence, until
    // shutdown.
    // The memory gate is fed by `metrics::spawn_memory_feed_task`.
    // The runtime builds the engine whenever scalo's `scaling` feature is
    // compiled, even with `scaling.enabled = false`, so this is `None` only in
    // a build without that feature.
    let signal_task = scaling.map(|scaling| {
        let consumer = Arc::clone(&consumer);
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let mut tick =
                tokio::time::interval(std::time::Duration::from_secs(SCALING_SIGNAL_INTERVAL_SECS));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    _ = tick.tick() => {
                        // assigned_lag = lag summed over THIS pod's ASSIGNED
                        // partitions (inherently per-pod, scale-invariant).
                        // Requires librdkafka statistics (statistics.interval.ms
                        // > 0, set in build_consumer_config); 0 if disabled.
                        let lag = total_consumer_lag(&consumer.stats()).max(0);
                        #[allow(clippy::cast_precision_loss)]
                        scaling.set_component("kafka_lag", lag as f64);
                    }
                }
            }
        })
    });

    let result = run_governed_pipeline(
        &engine,
        consumer.as_ref(),
        &producer,
        transform,
        &transform_metrics,
        ready_flag,
        shutdown,
        worker_pool,
        config.sink.topic.clone(),
    )
    .await;
    drop(producer);

    if let Some(task) = signal_task {
        task.abort();
    }

    result
}

/// Spawn the DLQ this deployment's config describes and give `engine` its
/// dead letters.
///
/// A record that is not JSON, fails its transform or cannot be serialised goes
/// there, as does one the sink would refuse for good (over its size ceiling).
/// Its block is released only once the DLQ holds it. The DLQ runs on its own token, so it outlives the pipeline
/// loop and takes the dead letters of the blocks drained at shutdown: shut it
/// down after the loop returns. With `enabled: false` such a record is dropped
/// and counted.
///
/// # Errors
///
/// `config` leaves the DLQ with no backend, or none of its backends starts: the
/// first dead letter would hold the pipeline for ever.
pub async fn with_dead_letter_queue(engine: &BatchEngine, config: &Config) -> crate::Result<Dlq> {
    let (dlq_config, kafka) = dead_letter_backends(config);
    let refused = |e| crate::Error::Config(format!("dlq: {e}"));
    dlq_config.validate().map_err(refused)?;
    let dlq = Dlq::spawn(
        &dlq_config,
        SERVICE,
        kafka.as_ref(),
        CancellationToken::new(),
    )
    .map_err(refused)?;
    // scalo starts a DLQ with no backend running, and says so only on a write.
    dlq.write_confirmed(Vec::new()).await.map_err(refused)?;
    if !dlq_config.enabled {
        warn!(
            "dlq.enabled is false: a record that fails to parse, transform or serialise, \
             or that the sink refuses for good, is dropped and counted"
        );
    }
    engine.set_dlq(Arc::new(dlq.clone()));
    Ok(dlq)
}

/// The directory the file DLQ keeps under `dlq.file.path`.
pub(crate) const SERVICE: &str = "dfe-transform-vrl";

/// The DLQ config, and the producer its Kafka backend is built on: the bus
/// sink's, else one on the bus source's broker.
///
/// With both sides direct there is no broker, so there is no Kafka backend and
/// no Kafka client, and dead letters go to the files.
fn dead_letter_backends(config: &Config) -> (DlqConfig, Option<KafkaConfig>) {
    let dlq = dead_letter_config(config);
    let kafka = if !config.sink.transport.is_direct() {
        Some(producer_config(config))
    } else if config.source.transport.is_direct() {
        None
    } else {
        let source = &config.source;
        let cluster = SinkConfig {
            brokers: source.brokers.clone(),
            sasl: source.sasl.clone(),
            tls: source.tls.clone(),
            allow_insecure_transport: source.allow_insecure_transport,
            librdkafka_options: source.librdkafka_options.clone(),
            ..SinkConfig::default()
        };
        Some(kafka::build_producer_config(
            &cluster,
            &config.pipeline.name,
        ))
    };
    (dlq, kafka)
}

/// The DLQ config start-up runs, with no Kafka backend where neither side has a
/// broker.
pub(crate) fn dead_letter_config(config: &Config) -> DlqConfig {
    let mut dlq = config.dlq.clone();
    dlq.kafka.enabled &=
        !(config.source.transport.is_direct() && config.sink.transport.is_direct());
    dlq
}

/// Start the direct transport's Push listener, armed from its first request.
///
/// Armed, a Push is answered only once its records are released, so no push
/// is acknowledged before the pipeline loop is running to deliver it. While
/// the governor's pressure holds the listener refuses pushes `UNAVAILABLE`,
/// and the responses it holds are leased on the memory guard.
///
/// # Errors
///
/// The listen address is invalid or cannot be bound.
pub async fn start_push_listener(
    config: &Config,
    governor: Option<&SelfRegulationGovernor>,
    memory_guard: &Arc<MemoryGuard>,
) -> crate::Result<GrpcTransport> {
    let grpc = push_listener_config(config);
    let builder = GrpcTransport::builder(&grpc)
        .acknowledgements(config.source.acknowledgements)
        .armed(true)
        .max_hold(push_max_hold())
        .memory_guard(Arc::clone(memory_guard));
    let builder = match governor {
        Some(governor) => builder.pressure(governor.pressure()),
        None => builder,
    };
    builder
        .start()
        .await
        .map_err(|e| crate::Error::Kafka(format!("failed to start Push listener: {e}")))
}

/// scalo's server config for the Push listener on `source.listen`.
fn push_listener_config(config: &Config) -> GrpcConfig {
    GrpcConfig {
        listen_tls: config.source.listen_tls.clone(),
        allow_insecure_transport: config.source.allow_insecure_transport,
        ..GrpcConfig::server(&config.source.listen)
    }
}

/// scalo's client config for the direct sink on `sink.endpoint`.
fn sink_grpc_config(config: &Config) -> GrpcConfig {
    GrpcConfig {
        send_timeout_ms: next_hop_send_timeout_ms(),
        tls: config.sink.endpoint_tls.clone(),
        ..GrpcConfig::client(&config.sink.endpoint)
    }
}

/// Build the sink for this deployment's transport.
///
/// `AnySender` keeps the driver one code path across both, and delegates
/// `send_batch` to the backend's native batch RPC.
///
/// # Errors
///
/// The sink transport cannot be created from `config.sink`.
pub async fn build_sender(config: &Config) -> crate::Result<AnySender> {
    if config.sink.transport.is_direct() {
        let transport = GrpcTransport::builder(&sink_grpc_config(config))
            .start_sender()
            .map_err(|e| crate::Error::Kafka(format!("failed to create gRPC sink: {e}")))?;
        info!(endpoint = %config.sink.endpoint, "gRPC sink initialised");
        return Ok(AnySender::Grpc(transport));
    }

    let transport = KafkaTransport::sender(&producer_config(config))
        .await
        .map_err(|e| crate::Error::Kafka(format!("failed to create producer: {e}")))?;
    Ok(AnySender::Kafka(transport))
}

/// The bus sink's producer config.
///
/// While a direct source holds its acknowledgements, a delivery report that
/// comes after the hold is spent is a duplicate in waiting: the sender was
/// already told to retry. So `message.timeout.ms` is capped at
/// [`next_hop_send_timeout_ms`], unless `sink.librdkafka_options` sets it
/// under either of its names.
fn producer_config(config: &Config) -> KafkaConfig {
    let mut producer = kafka::build_producer_config(&config.sink, &config.pipeline.name);
    let holds = config.source.transport.is_direct() && config.source.acknowledgements.enabled;
    // librdkafka reads both names as one setting.
    let overridden = ["message.timeout.ms", "delivery.timeout.ms"]
        .iter()
        .any(|key| config.sink.librdkafka_options.contains_key(*key));
    if holds && !overridden {
        let capped = u64::from(config.sink.message_timeout_ms).min(next_hop_send_timeout_ms());
        producer
            .librdkafka_overrides
            .insert("message.timeout.ms".to_string(), capped.to_string());
    }
    producer
}

/// Drive the mid-tier transform through [`BatchEngine::pipeline`].
///
/// `receiver` is the source (the optionally gated Kafka consumer, or the Push
/// listener). `sender` is the sink. The VRL transform is the `process` closure
/// and the produce is the `sink` closure. The loop owns batching, streaming
/// sub-blocks under pressure, and holding each block's source acknowledgement
/// until the sink has delivered it. Records `sender` would dead-letter rather
/// than send are taken out of the block before the sink is called.
///
/// Exposed `pub` so the e2e integration tests can drive a real Kafka round-trip
/// with pre-built transports + a stand-alone engine, without going through the
/// full `ServiceRuntime` bootstrap. `engine` needs a DLQ, from
/// [`with_dead_letter_queue`], before a record can fail.
///
/// # Errors
///
/// Returns an error when the pipeline loop fails, or when a record fails on an
/// `engine` with no DLQ.
#[allow(clippy::too_many_arguments)]
pub async fn run_governed_pipeline<R, S>(
    engine: &BatchEngine,
    receiver: &R,
    sender: &S,
    transform: impl Into<Transform>,
    transform_metrics: &Arc<TransformMetrics>,
    ready_flag: Arc<AtomicBool>,
    shutdown: CancellationToken,
    worker_pool: Option<Arc<AdaptiveWorkerPool>>,
    sink_topic: String,
) -> crate::Result<()>
where
    R: scalo::transport::TransportReceiver,
    S: TransportSender,
{
    ready_flag.store(true, Ordering::Release);
    if let Some(ref dfe) = transform_metrics.dfe {
        dfe.pipeline_ready(true);
    }
    info!("pipeline ready -- entering governed event loop");

    // ---- process: bytes -> VRL Value -> bytes, in parallel on the pool -------
    //
    // Runs the compiled VRL program across the block. A record that fails goes
    // to the loop as a dead letter. One the program aborts is removed and
    // counted in a marker record the sink takes back out. The commit_tokens flow
    // through untouched via `map_records`, so a fan-in never under-acks the
    // source offsets.
    let process = {
        let transform = transform.into();
        let transform_metrics = Arc::clone(transform_metrics);
        let worker_pool = worker_pool.clone();
        let sink_topic = Arc::<str>::from(sink_topic.as_str());
        move |batch: WorkBatch<R::Token>,
              scope: &scalo::worker::BatchScope<'_>|
              -> Result<WorkBatch<R::Token>, EngineError> {
            Ok(batch.map_records(|records| {
                let (records, dead) = transform_block(
                    records,
                    &transform.program,
                    transform.scale,
                    &sink_topic,
                    &transform_metrics,
                    worker_pool.as_ref(),
                );
                for entry in dead {
                    scope.dead_letter(entry);
                }
                records
            }))
        }
    };

    // ---- sink: send the whole out-batch via the producer ---------------------
    //
    // `send_batch` routes each record to its `key` (the Kafka destination topic
    // -- the configured sink topic, where there is one). The loop
    // releases the block's source only on `Ok`. See `settle_send` for how every
    // other result holds it.
    //
    // The sender counts its own `transport_*` series under its own transport
    // label, so the sink records only the metrics no transport emits.
    let sink_backend = sender.name();
    let sink = {
        let transform_metrics = Arc::clone(transform_metrics);
        move |out: &WorkBatch<R::Token>, pieces: &BlockPieces<'_>| {
            let transform_metrics = Arc::clone(&transform_metrics);
            // The engine's `Sink` bound returns an OWNED future (it cannot borrow
            // `out`), so clone the records into the async block. A clone shares
            // the record's payload and key.
            let (records, dropped) = split_dropped(&out.records);
            if dropped > 0 {
                // Records the program aborted: the block releases `Dropped`.
                pieces.piece().report(DeliveryStatus::Dropped);
            }
            // A piece per attempt, so the block's source is released only once
            // the send has been settled.
            let piece = (!records.is_empty()).then(|| pieces.piece());
            let refusals = pieces.refusals();
            async move {
                let Some(piece) = piece else {
                    return Ok(());
                };
                let start = Instant::now();
                let (result, dead_letters) = send_resolving(sender, &records, &refusals).await;
                settle_send(
                    result,
                    records.len() as u64,
                    dead_letters,
                    start.elapsed().as_secs_f64(),
                    sink_backend,
                    &transform_metrics,
                    piece,
                )
            }
        }
    };

    // No ticker: the produce is synchronous per block (no buffered sink to
    // flush on a timer), so there is nothing to fire between blocks.
    let run_result = engine
        .pipeline(receiver)
        .shutdown(shutdown)
        .sender(sender)
        .run_with_pieces(process, sink)
        .await;

    ready_flag.store(false, Ordering::Release);
    if let Some(ref dfe) = transform_metrics.dfe {
        dfe.pipeline_ready(false);
    }

    info!("closing transports");
    if let Err(e) = receiver.close().await {
        warn!(error = %e, "closing the source transport failed");
    }
    if let Err(e) = sender.close().await {
        warn!(error = %e, "closing the sink transport failed");
    }

    run_result.map_err(|e| crate::Error::Kafka(format!("pipeline engine error: {e}")))
}

/// What the loop is told about a record the sink transport dead-lettered.
const SINK_DEAD_LETTER_REASON: &str = "the sink transport dead-lettered the record";

/// Send `records`, resolving a `FilteredDlq` or `Reject` answer.
///
/// Neither answer names the record it is for, and a broker that refuses one
/// record refuses the batch it travelled in. So a block that gets one is sent
/// again as two halves, down to the record that is refused by itself, which
/// goes back to the pipeline through `refusals` and is written to the DLQ
/// before the source is released. The rest can go out again: a duplicate,
/// never a loss.
///
/// Returns the verdict for the block, and how many records were handed back.
/// A `FilteredDlq` or `Reject` never comes back as the verdict.
async fn send_resolving<S: TransportSender>(
    sender: &S,
    records: &[Record],
    refusals: &Refusals,
) -> (SendResult, u64) {
    let mut dead_letters = 0;
    // The next part to send is last, so the parts go out in record order.
    let mut parts = vec![records];
    while let Some(part) = parts.pop() {
        match (sender.send_batch(part).await, part) {
            (SendResult::Ok, _) => {}
            (answer @ (SendResult::FilteredDlq | SendResult::Reject(_)), [record]) => {
                refusals.dead_letter(record, dead_letter_reason(&answer));
                dead_letters += 1;
            }
            (SendResult::FilteredDlq | SendResult::Reject(_), _) => {
                let (first, second) = part.split_at(part.len() / 2);
                parts.extend([second, first]);
            }
            (refused, _) => return (refused, dead_letters),
        }
    }
    (SendResult::Ok, dead_letters)
}

/// The DLQ reason for a record the sink dead-lettered or refused for good.
fn dead_letter_reason(answer: &SendResult) -> String {
    match answer {
        SendResult::Reject(e) => format!("the sink refused the record for good: {e}"),
        _ => SINK_DEAD_LETTER_REASON.to_string(),
    }
}

/// Meter one sink call and turn its [`SendResult`] into the loop's verdict.
///
/// A failure the sender calls recoverable is returned transient, so the loop
/// holds the block and sends it again after a backoff -- or, for a Push
/// source, answers `UNAVAILABLE` at the hold deadline so the sender retries.
/// Only a permanent failure stops the loop.
///
/// `piece` reports `Delivered`, the floor of the merge, and leaves the block's
/// status to the loop's own piece. `dead_letters` of the `record_count`
/// records went back through the refusals, and count filtered, not delivered.
#[allow(clippy::too_many_arguments)]
fn settle_send(
    result: SendResult,
    record_count: u64,
    dead_letters: u64,
    elapsed_secs: f64,
    sink_backend: &'static str,
    transform_metrics: &TransformMetrics,
    piece: PieceFinalizer,
) -> Result<(), EngineError> {
    piece.report(DeliveryStatus::Delivered);
    match result {
        SendResult::Ok => {
            let delivered = record_count.saturating_sub(dead_letters);
            if let Some(ref dfe) = transform_metrics.dfe {
                dfe.records_delivered(delivered);
                if dead_letters > 0 {
                    dfe.records_filtered(dead_letters);
                }
            }
            if let Some(ref app) = transform_metrics.app {
                app.record_processed(delivered);
            }
            if let Some(ref sm) = transform_metrics.sink {
                sm.record_duration(sink_backend, elapsed_secs);
            }
            if dead_letters > 0 && log_sampled(&FILTERED_BLOCKS, 100) {
                warn!(
                    dead_letters,
                    backend = sink_backend,
                    total = FILTERED_BLOCKS.load(Ordering::Relaxed),
                    "the sink dead-lettered records the screen let through; they go to \
                     the DLQ (sampled 1/100)"
                );
            }
            trace!(records = delivered, dead_letters, "produced batch");
            Ok(())
        }
        // `send_resolving` answers a `FilteredDlq` and a `Reject` itself.
        SendResult::FilteredDlq | SendResult::Reject(_) => {
            unreachable!(
                "invariant: a FilteredDlq or Reject is resolved before the send is settled"
            )
        }
        SendResult::Backpressured | SendResult::RetryAfter(_) => {
            if let Some(ref bp) = transform_metrics.backpressure {
                bp.record_event();
            }
            Err(scalo::TransportError::Backpressure.into())
        }
        SendResult::Fatal(e) if e.is_recoverable() => {
            if let Some(ref bp) = transform_metrics.backpressure {
                bp.record_event();
            }
            Err(EngineError::Transport(e))
        }
        SendResult::Fatal(e) => {
            transform_metrics.record_produce_error();
            Err(EngineError::Sink(format!("produce failed: {e}")))
        }
    }
}

/// The program a pipeline runs, and the scale its limits were compiled at.
#[derive(Clone, Debug)]
pub struct Transform {
    pub program: Arc<Program>,
    pub scale: Scale,
}

impl From<Arc<Program>> for Transform {
    fn from(program: Arc<Program>) -> Self {
        Self {
            program,
            scale: Scale::default(),
        }
    }
}

/// Header of the marker record [`transform_block`] appends, carrying how many
/// records the program aborted.
const DROPPED_HEADER: &str = "x-dfe-transform-vrl-dropped";

/// [`transform_records`] over one block, with a marker record appended when
/// the program aborted any.
///
/// `process` has no way to report a status of its own, so the count rides in
/// the block to the sink, which takes the marker out and releases the block
/// `Dropped`. A block whose every record was aborted still reaches the sink
/// that way.
fn transform_block(
    records: Vec<Record>,
    program: &Program,
    scale: Scale,
    sink_topic: &Arc<str>,
    transform_metrics: &TransformMetrics,
    worker_pool: Option<&Arc<AdaptiveWorkerPool>>,
) -> (Vec<Record>, Vec<FilteredDlqEntry>) {
    let received = records.len();
    let (mut out, dead) = transform_records(
        records,
        program,
        scale,
        sink_topic,
        transform_metrics,
        worker_pool,
    );
    let dropped = received.saturating_sub(out.len() + dead.len());
    if dropped > 0 {
        out.push(Record {
            payload: Bytes::new(),
            key: None,
            headers: vec![(Arc::from(DROPPED_HEADER), Bytes::from(dropped.to_string()))],
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        });
    }
    (out, dead)
}

/// The records of a block to send, and how many the program aborted.
fn split_dropped(records: &[Record]) -> (Vec<Record>, u64) {
    let mut dropped = 0_u64;
    let send = records
        .iter()
        .filter(|record| {
            let Some(count) = record.header(DROPPED_HEADER) else {
                return true;
            };
            dropped += std::str::from_utf8(count)
                .ok()
                .and_then(|count| count.parse::<u64>().ok())
                .unwrap_or(1);
            false
        })
        .cloned()
        .collect();
    (send, dropped)
}

/// Transform a block of [`Record`]s through the VRL program.
///
/// Each record is parsed, run and serialised in one step on the pool, a long
/// one by itself. Returns the surviving records and the dead letters: a
/// record that is not JSON, that a transform error fails or that cannot be
/// serialised. One a VRL `abort` drops is in neither, and each failure and
/// abort is metered. Each surviving record's `key` is the sink topic, which the
/// sender reads as the destination (scalo-rs#78). A direct sink can have none.
#[expect(
    clippy::cast_precision_loss,
    reason = "a histogram takes a count as f64"
)]
fn transform_records(
    records: Vec<Record>,
    program: &Program,
    scale: Scale,
    sink_topic: &Arc<str>,
    transform_metrics: &TransformMetrics,
    worker_pool: Option<&Arc<AdaptiveWorkerPool>>,
) -> (Vec<Record>, Vec<FilteredDlqEntry>) {
    let batch_len = records.len();
    if batch_len == 0 {
        return (records, Vec::new());
    }

    let batch_bytes: u64 = records.iter().map(|r| r.payload.len() as u64).sum();

    // Layer 1: ServiceMetrics (platform)
    if let Some(ref dfe) = transform_metrics.dfe {
        dfe.records_received(batch_len as u64);
    }
    // Layer 2: AppMetrics (common group). Its `records_received_total` is the
    // platform series above, so counting it here as well doubles every record.
    if let Some(ref app) = transform_metrics.app {
        app.record_bytes_received(batch_bytes);
    }
    // Layer 3: app-specific
    transform_metrics.batch_size.record(batch_len as f64);

    let indexed: Vec<Input> = records
        .into_iter()
        .enumerate()
        .map(|(index, rec)| Input {
            index,
            payload: rec.payload,
            key: rec.key,
        })
        .collect();

    // Each record is parsed, run and serialised in one step, so its values drop
    // before the next one starts and a block holds only the output bytes.
    let destination = (!sink_topic.is_empty()).then_some(sink_topic);
    let one = |input: Input| -> (Outcome, [Duration; 3]) {
        let mut took = [Duration::ZERO; 3];
        let start = Instant::now();
        let parsed = deserialize_at(&input.payload, scale);
        let read = Instant::now();
        took[0] = read - start;
        let mut value = match parsed {
            Ok(value) => value,
            Err(e @ crate::Error::OverValueLimit(_)) => {
                return (Outcome::OverLimit(input, e.to_string()), took);
            }
            Err(e) => return (Outcome::NotJson(input, e.to_string()), took),
        };

        // The program's own result goes at once, the event it wrote stays.
        let ran = run_capped(program, &mut value).map(drop);
        let executed = Instant::now();
        took[1] = executed - read;
        match ran {
            Ok(()) => {}
            Err(crate::Error::VrlAbort(reason)) => {
                let index = input.index;
                return (Outcome::Aborted { index, reason }, took);
            }
            Err(e) => return (Outcome::Failed(input, e.to_string()), took),
        }

        let serialised = serialize_event(&value);
        drop(value);
        took[2] = executed.elapsed();
        match serialised {
            Ok(payload) => {
                let record = Record {
                    payload: Bytes::from(payload),
                    key: destination.cloned(),
                    headers: Vec::new(),
                    metadata: RecordMeta {
                        timestamp_ms: None,
                        format: PayloadFormat::Json,
                    },
                };
                (Outcome::Sent(record), took)
            }
            Err(e) => (Outcome::NotSerialised(input, e.to_string()), took),
        }
    };
    let outcomes = run_block(indexed, worker_pool, one);

    let mut out_records: Vec<Record> = Vec::with_capacity(batch_len);
    let mut dead = Vec::new();
    let mut parsed = 0_u64;
    let mut spent = [Duration::ZERO; 3];
    for (outcome, took) in outcomes {
        for (total, took) in spent.iter_mut().zip(took) {
            *total += took;
        }
        let is_unread = matches!(outcome, Outcome::NotJson(..) | Outcome::OverLimit(..));
        parsed += u64::from(!is_unread);
        match outcome {
            Outcome::Sent(record) => out_records.push(record),
            // The error text can quote the record, so it is logged at debug only.
            Outcome::NotJson(input, e) => {
                if log_sampled(&DESER_ERRORS, 1000) {
                    debug!(error = %e, total = DESER_ERRORS.load(Ordering::Relaxed), "deserialise failure (sampled 1/1000)");
                }
                transform_metrics.record_deser_error();
                dead.push(input.dead_letter(e));
            }
            Outcome::OverLimit(input, e) => {
                if log_sampled(&LIMIT_ERRORS, 1000) {
                    debug!(error = %e, total = LIMIT_ERRORS.load(Ordering::Relaxed), "record over the value limit (sampled 1/1000)");
                }
                transform_metrics.record_over_limit();
                dead.push(input.dead_letter(e));
            }
            Outcome::Aborted { index, reason } => {
                debug!(reason = %reason, index, "event dropped by VRL abort");
                transform_metrics.abort_total.increment(1);
                if let Some(ref dfe) = transform_metrics.dfe {
                    dfe.records_filtered(1);
                }
            }
            Outcome::Failed(input, e) => {
                if log_sampled(&VRL_ERRORS, 1000) {
                    debug!(error = %e, total = VRL_ERRORS.load(Ordering::Relaxed), "VRL transform error (sampled 1/1000)");
                }
                trace!(stage = "vrl_transform", error = %e, index = input.index, "message error routing");
                transform_metrics.record_transform_error();
                dead.push(input.dead_letter(e));
            }
            Outcome::NotSerialised(input, e) => {
                if log_sampled(&SER_ERRORS, 1000) {
                    warn!(error = %e, total = SER_ERRORS.load(Ordering::Relaxed), "serialise failure (sampled 1/1000)");
                }
                transform_metrics.record_serialise_error();
                dead.push(input.dead_letter(e));
            }
        }
    }

    let [deser_time, vrl_time, ser_time] = spent;
    transform_metrics
        .deserialise_duration
        .record(deser_time.as_secs_f64());
    if parsed > 0 {
        transform_metrics.record_format("json", parsed);
    }
    transform_metrics
        .execute_duration
        .record(vrl_time.as_secs_f64());
    transform_metrics
        .serialise_duration
        .record(ser_time.as_secs_f64());

    (out_records, dead)
}

/// Parse a JSON payload into a VRL Value.
///
/// `sonic_rs`'s serde path refuses nesting past 254 levels, which a 2 MiB release worker stack
/// holds, so this needs no depth pre-check. A payload holding more values than
/// `parse_json` takes fails before anything is built from it.
#[doc(hidden)]
pub fn deserialize_event(payload: &[u8]) -> crate::Result<Value> {
    deserialize_at(payload, Scale::default())
}

/// [`deserialize_event`], on a value limit multiplied by `scale`.
fn deserialize_at(payload: &[u8], scale: Scale) -> crate::Result<Value> {
    if json_units(payload) > scale.values() {
        return Err(crate::Error::OverValueLimit(scale.values()));
    }
    sonic_rs::from_slice(payload)
        .map_err(|e| crate::Error::Serialisation(format!("payload is not JSON: {e}")))
}

#[doc(hidden)]
pub fn serialize_event(value: &Value) -> crate::Result<Vec<u8>> {
    sonic_rs::to_vec(value).map_err(|e| crate::Error::Serialisation(format!("JSON serialise: {e}")))
}

// The integration and e2e tests' port picker, so a listener here also binds below 10240.
#[cfg(test)]
#[allow(clippy::expect_used)]
#[path = "../tests/common/ports.rs"]
mod test_ports;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::needless_raw_string_hashes
)]
mod tests {
    use super::*;

    #[test]
    fn the_dlq_takes_a_kafka_backend_only_where_a_side_has_a_broker() {
        use crate::config::Transport::{Bus, Direct};
        for (source, sink, broker) in [
            (Bus, Bus, Some("sink:9092")),
            (Direct, Bus, Some("sink:9092")),
            (Bus, Direct, Some("source:9092")),
            (Direct, Direct, None),
        ] {
            let mut config = Config::default();
            config.source.transport = source;
            config.source.brokers = vec!["source:9092".to_string()];
            config.sink.transport = sink;
            config.sink.brokers = vec!["sink:9092".to_string()];
            let (dlq, kafka) = dead_letter_backends(&config);
            assert_eq!(
                kafka.map(|k| k.brokers.join(",")).as_deref(),
                broker,
                "{source:?} to {sink:?}"
            );
            assert_eq!(
                dlq.kafka.enabled,
                broker.is_some(),
                "{source:?} to {sink:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_dlq_starts_only_where_a_backend_does() {
        use crate::config::Transport::{Bus, Direct};
        use scalo::dlq::DlqMode;
        use scalo::worker::WorkerPoolConfig;
        use scalo::worker::engine::BatchProcessingConfig;
        type Edit<'a> = Option<&'a dyn Fn(&mut Config)>;

        let dir = tempfile::tempdir().unwrap();
        let taken = dir.path().join("taken");
        std::fs::write(&taken, b"a file, so no directory can be made here").unwrap();
        let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
            min_threads: 1,
            max_threads: 1,
            ..Default::default()
        }));
        let engine = BatchEngine::with_pool(pool, BatchProcessingConfig::default());
        let shut = dir.path().join("shut");
        std::fs::create_dir_all(shut.join(SERVICE).join("dlq.ndjson")).unwrap();
        let file_only = |config: &mut Config| {
            config.source.transport = Bus;
            config.sink.transport = Bus;
            config.dlq.mode = DlqMode::FileOnly;
        };
        let off = |config: &mut Config| config.dlq.enabled = false;
        let no_file = |config: &mut Config| config.dlq.file.enabled = false;
        let topic_only = |config: &mut Config| {
            config.source.transport = Bus;
            config.source.brokers = vec!["127.0.0.1:9".to_string()];
            config.source.allow_insecure_transport = true;
            config.dlq.mode = DlqMode::KafkaOnly;
        };
        let refused_producer = |config: &mut Config| {
            topic_only(config);
            config.source.librdkafka_options.insert(
                "max.in.flight.requests.per.connection".to_string(),
                "10".to_string(),
            );
        };
        let edits: [(&str, _, Edit<'_>, bool); 8] = [
            ("kafka_only", taken.clone(), Some(&topic_only), true),
            (
                "a producer librdkafka refuses",
                taken.clone(),
                Some(&refused_producer),
                false,
            ),
            ("writable", dir.path().join("dlq"), None, true),
            ("a live file that will not open", shut, None, false),
            ("not a directory", taken.clone(), None, false),
            (
                "file_only on the bus",
                taken.clone(),
                Some(&file_only),
                false,
            ),
            ("disabled", taken, Some(&off), true),
            ("no backend", dir.path().join("dlq"), Some(&no_file), false),
        ];
        for (label, path, edit, starts) in edits {
            let mut config = Config::default();
            config.source.transport = Direct;
            config.sink.transport = Direct;
            if let Some(edit) = edit {
                edit(&mut config);
            }
            config.dlq.file.path = path;
            let started = with_dead_letter_queue(&engine, &config).await;
            assert_eq!(started.is_ok(), starts, "{label}");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let live = dir.path().join("dlq").join(SERVICE).join("dlq.ndjson");
            let mode = std::fs::metadata(live).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "dead letters are the service's alone");
        }
    }

    #[test]
    fn test_deserialize_json() {
        let json = br#"{"key": "value"}"#;
        let value = deserialize_event(json).unwrap();
        let obj = value.as_object().unwrap();
        assert_eq!(obj.get("key"), Some(&Value::from("value")));
    }

    #[test]
    fn deserialize_event_takes_a_payload_to_its_value_limit_and_no_further() {
        let zeros = |n: usize| format!("[{}]", vec!["0"; n].join(","));
        let most = Scale::default().values();
        assert!(deserialize_event(zeros(most - 2).as_bytes()).is_ok());
        let err = deserialize_event(zeros(most - 1).as_bytes()).unwrap_err();
        assert!(err.to_string().contains("JSON values"), "got: {err}");
        assert!(deserialize_at(zeros(most - 1).as_bytes(), Scale::new(2)).is_ok());
        // Marks inside a string aren't values, an escape ahead of them or not.
        for escapes in ["", r#"\"\\"#] {
            let commas = format!(r#"{{"m":"{escapes}{}"}}"#, ",".repeat(most + 1));
            assert!(deserialize_event(commas.as_bytes()).is_ok(), "{escapes}");
        }
    }

    #[test]
    fn a_payload_that_is_not_json_is_refused_by_name() {
        let err = deserialize_event(b"\x00\x00\x02\x00").unwrap_err();
        assert!(
            err.to_string().contains("payload is not JSON"),
            "the refusal must say why, got: {err}"
        );
    }

    #[test]
    fn test_serialize_roundtrip_json() {
        let original = Value::from(serde_json::json!({"a": 1, "b": "hello"}));
        let bytes = serialize_event(&original).unwrap();
        let recovered = deserialize_event(&bytes).unwrap();
        assert_eq!(
            original.as_object().unwrap().get("a"),
            recovered.as_object().unwrap().get("a"),
        );
    }

    /// `source.listen_tls` and `sink.endpoint_tls` from the config file reach
    /// scalo's listener and client configs, and neither is set by default.
    #[test]
    fn grpc_tls_sections_reach_the_transport_configs() {
        use scalo::tls::{ClientTlsConfig, CryptoProfile, ServerTlsConfig, TrustChoice};

        let yaml = "source:\n  transport: direct\n  listen: 0.0.0.0:6000\n  listen_tls:\n    \
                    profile: cnsa2\n    cert_file: /etc/tls/tls.crt\n    key_file: /etc/tls/tls.key\n\
                    sink:\n  transport: direct\n  endpoint: https://dfe-loader:6000\n  endpoint_tls:\n    \
                    profile: cnsa2\n    trust: bundle\n    ca_paths: /etc/tls/ca.crt\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();

        let listener = push_listener_config(&config);
        assert_eq!(listener.listen.as_deref(), Some("0.0.0.0:6000"));
        assert_eq!(
            listener.listen_tls,
            Some(ServerTlsConfig {
                profile: CryptoProfile::Cnsa2,
                ..ServerTlsConfig::from_files("/etc/tls/tls.crt", "/etc/tls/tls.key")
            })
        );

        let sink = sink_grpc_config(&config);
        assert_eq!(sink.endpoint.as_deref(), Some("https://dfe-loader:6000"));
        assert_eq!(sink.send_timeout_ms, next_hop_send_timeout_ms());
        assert_eq!(
            sink.tls,
            Some(ClientTlsConfig {
                profile: CryptoProfile::Cnsa2,
                trust: TrustChoice::Bundle,
                ca_paths: vec!["/etc/tls/ca.crt".into()],
                ..ClientTlsConfig::default()
            })
        );

        let plaintext = Config::default();
        assert_eq!(push_listener_config(&plaintext).listen_tls, None);
        assert_eq!(sink_grpc_config(&plaintext).tls, None);
    }

    /// Production refuses a plaintext Push listener off loopback until
    /// `source.allow_insecure_transport` opts in.
    #[test]
    fn a_production_plaintext_listener_binds_only_with_the_opt_in() {
        let runtime = this_thread_runtime();
        let memory_guard = Arc::new(MemoryGuard::new(scalo::memory::MemoryGuardConfig::default()));
        for (allow_insecure_transport, refused) in [(false, true), (true, false)] {
            let mut config = Config::default();
            config.source.transport = crate::config::Transport::Direct;
            config.source.listen = "0.0.0.0:0".to_string();
            config.source.allow_insecure_transport = allow_insecure_transport;
            let started = temp_env::with_vars(
                [
                    ("APP_ENV", Some("production")),
                    ("ENVIRONMENT", None),
                    ("ENV", None),
                ],
                || runtime.block_on(start_push_listener(&config, None, &memory_guard)),
            );
            match started {
                Ok(listener) => {
                    assert!(!refused, "a plaintext listener bound in production");
                    runtime
                        .block_on(scalo::transport::TransportBase::close(&listener))
                        .expect("close the listener");
                }
                Err(e) => {
                    assert!(refused, "allow_insecure_transport: {e}");
                    assert!(e.to_string().contains("allow_insecure_transport"), "{e}");
                }
            }
        }
    }

    /// Aborted records don't change which source acks are returned.
    #[test]
    fn test_transform_records_preserves_tokens_on_fan_in() {
        use scalo::transport::CommitToken;

        #[derive(Debug, Clone, PartialEq, Eq)]
        struct TestToken(u64);
        impl std::fmt::Display for TestToken {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "tok-{}", self.0)
            }
        }
        impl CommitToken for TestToken {}

        let fns = vrl::stdlib::all();
        let program = vrl::compiler::compile(
            r#"if .drop == true { abort } else { .processed = true }"#,
            &fns,
        )
        .expect("VRL compile failed")
        .program;

        // 4 records, 2 marked to abort (fan-in 4 -> 2).
        let records: Vec<Record> = (0..4)
            .map(|i| {
                let drop = i % 2 == 0;
                let payload = format!(r#"{{"id":{i},"drop":{drop}}}"#);
                Record {
                    payload: Bytes::from(payload.into_bytes()),
                    key: None,
                    headers: Vec::new(),
                    metadata: RecordMeta {
                        timestamp_ms: None,
                        format: PayloadFormat::Json,
                    },
                }
            })
            .collect();

        let batch: WorkBatch<TestToken> =
            WorkBatch::new(records, vec![TestToken(10), TestToken(11)]);
        let metrics = TransformMetrics::default();
        let sink_topic: Arc<str> = Arc::from("out");

        let out = batch.map_records(|recs| {
            transform_records(
                recs,
                &program,
                Scale::default(),
                &sink_topic,
                &metrics,
                None,
            )
            .0
        });

        // 2 survived the abort fan-in...
        assert_eq!(out.records.len(), 2, "two records dropped by abort");
        // ...but the source acks are untouched.
        assert_eq!(out.commit_tokens, vec![TestToken(10), TestToken(11)]);
        // surviving records route to the sink topic.
        for r in &out.records {
            assert_eq!(r.key.as_deref(), Some("out"));
            let v = deserialize_event(&r.payload).unwrap();
            assert_eq!(
                v.as_object().unwrap().get("processed"),
                Some(&Value::Boolean(true))
            );
        }
    }

    #[test]
    fn a_dead_letter_reason_is_cut_on_a_character() {
        let input = Input {
            index: 0,
            payload: Bytes::from_static(b"{}"),
            key: None,
        };
        let reason = format!("a{}", "\u{e9}".repeat(REASON_CAP));
        let held = reason.capacity();
        let entry = input.dead_letter(reason);
        let kept = "\u{e9}".repeat(REASON_CAP / 2 - 1);
        assert_eq!(entry.reason, format!("a{kept}"));
        assert!(entry.reason.capacity() < held);
    }

    #[test]
    fn a_failure_is_cut_before_its_block_holds_it() {
        type Text = fn(crate::Error) -> Option<String>;
        let cases: [(&str, Text); 2] = [
            ("assert!(false, message: string!(.m))", |e| match e {
                crate::Error::VrlRuntime(message) => Some(message),
                _ => None,
            }),
            ("abort string!(.m)", |e| match e {
                crate::Error::VrlAbort(message) => Some(message),
                _ => None,
            }),
        ];
        for (source, text) in cases {
            let program = crate::engine::compiler::compile_vrl(source, None)
                .expect("VRL compile")
                .program;
            let mut value = Value::from(serde_json::json!({ "m": "x".repeat(4 * REASON_CAP) }));
            let error = run_capped(&program, &mut value).expect_err(source);
            let message = text(error).expect(source);
            assert_eq!(message.len(), REASON_CAP, "{source}");
            assert!(message.ends_with(&"x".repeat(REASON_CAP / 2)), "{message}");
            assert!(message.capacity() < 4 * REASON_CAP, "{source}");
        }
    }

    /// A record that fails to parse or transform is a dead letter, as it arrived,
    /// and the rest of its block is transformed. An aborted record is neither.
    #[test]
    fn a_failed_record_is_a_dead_letter_and_an_aborted_one_is_not() {
        let program = crate::engine::compiler::compile_vrl(
            "if .drop == true { abort }\n.n = to_int!(.n)",
            None,
        )
        .expect("VRL compile")
        .program;
        let cases = [
            (r#"{"n":"1"}"#, None),
            (r#"{"n":"x"}"#, Some("VRL runtime error")),
            ("{not json", Some("payload is not JSON")),
            (r#"{"drop":true}"#, None),
        ];
        let topic: Arc<str> = Arc::from("in");
        let records = cases
            .iter()
            .map(|(payload, _)| Record {
                payload: Bytes::from_static(payload.as_bytes()),
                key: Some(Arc::clone(&topic)),
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
            .collect();

        let capture = Capture::default();
        let manager = MetricsManager::new("test_failed_and_aborted");
        let sink_topic: Arc<str> = Arc::from("out");
        let (out, dead) = metrics::with_local_recorder(&capture, || {
            let metrics = TransformMetrics::new(&manager, "0.1.0", "ffff");
            let scale = Scale::default();
            transform_block(records, &program, scale, &sink_topic, &metrics, None)
        });
        let (out, dropped) = split_dropped(&out);

        let parsed = capture.counter("records_format_total", &[("format", "json")]);
        assert_eq!(
            parsed,
            Some(3),
            "a record the program fails or drops is JSON"
        );

        assert_eq!(dropped, 1, "the marker counts the abort and no dead letter");
        assert_eq!(out.len(), 1, "only the good record survives");
        assert_eq!(out[0].payload.as_ref(), br#"{"n":1}"#);
        let mut want: Vec<(&str, &str)> = cases
            .iter()
            .filter_map(|(payload, why)| why.map(|why| (*payload, why)))
            .collect();
        want.sort_unstable();
        let mut held: Vec<(&[u8], &FilteredDlqEntry)> =
            dead.iter().map(|d| (d.payload.as_slice(), d)).collect();
        held.sort_unstable_by_key(|(payload, _)| *payload);
        assert_eq!(held.len(), want.len(), "{dead:?}");
        for ((payload, entry), (input, why)) in held.into_iter().zip(want) {
            assert_eq!(payload, input.as_bytes());
            assert_eq!(entry.key.as_deref(), Some("in"));
            assert!(entry.reason.contains(why), "{input}: {}", entry.reason);
        }
    }

    /// scalo's loop retries an `EngineError::Transport` whose error is
    /// recoverable and stops on anything else, so this is the line between a
    /// held block and a stopped pipeline.
    #[test]
    fn a_recoverable_send_failure_holds_the_block_for_a_retry() {
        let metrics = TransformMetrics::default();
        let settle = |result| {
            let (piece, _merged) = one_piece();
            settle_send(result, 3, 0, 0.1, "grpc", &metrics, piece)
        };

        for verdict in [
            settle(SendResult::Backpressured),
            settle(SendResult::Fatal(scalo::TransportError::Timeout)),
            settle(SendResult::Fatal(scalo::TransportError::Backpressure)),
        ] {
            assert!(
                matches!(verdict, Err(EngineError::Transport(ref e)) if e.is_recoverable()),
                "a recoverable failure must come back retryable, got {verdict:?}"
            );
        }
    }

    #[test]
    fn a_permanent_send_failure_stops_the_loop() {
        let metrics = TransformMetrics::default();

        for permanent in [
            scalo::TransportError::Send("topic authorisation failed".into()),
            scalo::TransportError::Closed,
        ] {
            let (piece, _merged) = one_piece();
            let verdict = settle_send(
                SendResult::Fatal(permanent),
                3,
                0,
                0.1,
                "kafka",
                &metrics,
                piece,
            );
            assert!(matches!(verdict, Err(EngineError::Sink(_))), "{verdict:?}");
        }
    }

    /// The piece a sink call reports into, sealed as the loop seals it, and
    /// the status the block is released with.
    fn one_piece() -> (PieceFinalizer, std::sync::mpsc::Receiver<DeliveryStatus>) {
        let (released, merged) = std::sync::mpsc::channel();
        let block = scalo::transport::BatchFinalizer::new(move |status| {
            let _ = released.send(status);
        });
        let piece = block.piece();
        block.seal();
        (piece, merged)
    }

    /// A sender scripted to answer `FilteredDlq`, or `Reject` when `rejects`,
    /// for the record `{"i":1}`, and for any block holding it.
    struct Scripted {
        attempts: std::sync::atomic::AtomicUsize,
        every_record: bool,
        rejects: bool,
        /// The attempt from which every answer is `Backpressured`.
        busy_from: usize,
        sent: std::sync::Mutex<Vec<Bytes>>,
    }

    impl Scripted {
        fn new(every_record: bool) -> Self {
            Self {
                attempts: std::sync::atomic::AtomicUsize::new(0),
                every_record,
                rejects: false,
                busy_from: usize::MAX,
                sent: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn rejecting(every_record: bool) -> Self {
            Self {
                rejects: true,
                ..Self::new(every_record)
            }
        }

        fn attempts(&self) -> usize {
            self.attempts.load(Ordering::Relaxed)
        }
    }

    impl scalo::transport::TransportBase for Scripted {
        fn close(
            &self,
        ) -> impl std::future::Future<Output = scalo::transport::TransportResult<()>> + Send
        {
            std::future::ready(Ok(()))
        }
        fn is_healthy(&self) -> bool {
            true
        }
        fn name(&self) -> &'static str {
            "scripted"
        }
        fn delivery_guarantee(&self) -> scalo::transport::DeliveryGuarantee {
            scalo::transport::DeliveryGuarantee::Acknowledged
        }
    }

    impl TransportSender for Scripted {
        fn send(
            &self,
            _destination: &str,
            _payload: Bytes,
        ) -> impl std::future::Future<Output = SendResult> + Send {
            std::future::ready(SendResult::Ok)
        }

        fn send_batch(
            &self,
            records: &[Record],
        ) -> impl std::future::Future<Output = SendResult> + Send {
            let attempt = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;
            let dead =
                self.every_record || records.iter().any(|r| r.payload.as_ref() == br#"{"i":1}"#);
            let busy = attempt >= self.busy_from;
            if !dead && !busy {
                let mut sent = self.sent.lock().expect("sent");
                sent.extend(records.iter().map(|r| r.payload.clone()));
            }
            std::future::ready(match (dead, self.rejects) {
                _ if busy => SendResult::Backpressured,
                (false, _) => SendResult::Ok,
                (true, false) => SendResult::FilteredDlq,
                (true, true) => SendResult::Reject(scalo::TransportError::Send("refused".into())),
            })
        }
    }

    /// `count` records addressed at the sink topic.
    fn numbered(count: usize) -> Vec<Record> {
        let topic: Arc<str> = Arc::from("out");
        (0..count)
            .map(|i| Record {
                payload: Bytes::from(format!("{{\"i\":{i}}}")),
                key: Some(Arc::clone(&topic)),
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
            .collect()
    }

    /// How many records `refusals` holds: its `Debug` is the only reader.
    fn handed_back(refusals: &Refusals) -> usize {
        let shown = format!("{refusals:?}");
        let (_, count) = shown
            .split_once("records: ")
            .expect("Refusals shows its count");
        count
            .trim_end_matches(" }")
            .parse()
            .expect("the count is a number")
    }

    /// A refused block is halved until the refused record stands by itself, so
    /// finding it takes two sends a halving, not one a record.
    #[tokio::test]
    async fn a_partly_sent_block_hands_back_only_its_dead_letter() {
        for (records, attempts) in [(3, 5), (1024, 21)] {
            for sender in [Scripted::new(false), Scripted::rejecting(false)] {
                let refusals = Refusals::default();

                let (result, dead_letters) =
                    send_resolving(&sender, &numbered(records), &refusals).await;

                assert!(matches!(result, SendResult::Ok), "{result:?}");
                assert_eq!(sender.attempts(), attempts, "{records} records");
                assert_eq!(dead_letters, 1);
                assert_eq!(handed_back(&refusals), 1);
                let mut kept = numbered(records);
                kept.remove(1);
                let kept: Vec<Bytes> = kept.into_iter().map(|r| r.payload).collect();
                assert_eq!(*sender.sent.lock().expect("sent"), kept, "in record order");
            }
        }
    }

    /// A retryable answer to any part is the block's answer, so the loop holds it.
    #[tokio::test]
    async fn a_busy_sender_partway_through_the_halving_is_not_an_ok() {
        for busy_from in 2..=5 {
            let sender = Scripted {
                busy_from,
                ..Scripted::new(false)
            };

            let (result, _) = send_resolving(&sender, &numbered(3), &Refusals::default()).await;

            assert!(
                matches!(result, SendResult::Backpressured),
                "busy from attempt {busy_from}: {result:?}"
            );
            assert_eq!(sender.attempts(), busy_from);
        }
    }

    /// A block of one names its record: it is the dead letter, and no resend
    /// is needed.
    #[tokio::test]
    async fn a_block_of_one_answered_filtered_is_its_own_dead_letter() {
        for sender in [Scripted::new(true), Scripted::rejecting(true)] {
            let refusals = Refusals::default();

            let (result, dead_letters) = send_resolving(&sender, &numbered(1), &refusals).await;

            assert!(matches!(result, SendResult::Ok), "{result:?}");
            assert_eq!(sender.attempts(), 1);
            assert_eq!((dead_letters, handed_back(&refusals)), (1, 1));
        }
    }

    /// A block with dead letters still releases its source, as delivered: the
    /// dead letters went to the DLQ through the refusals, and the rest was sent.
    #[tokio::test]
    async fn a_block_with_a_dead_letter_is_released_delivered() {
        let metrics = TransformMetrics::default();
        let released = |result: SendResult, dead_letters| {
            let (piece, merged) = one_piece();
            let verdict = settle_send(result, 3, dead_letters, 0.1, "grpc", &metrics, piece);
            (verdict, merged.try_recv().expect("the piece reported"))
        };

        let (verdict, status) = released(SendResult::Ok, 1);
        assert!(verdict.is_ok(), "{verdict:?}");
        assert_eq!(status, DeliveryStatus::Delivered);

        // Any other result leaves the block's status to the loop's own piece.
        for result in [
            SendResult::Backpressured,
            SendResult::Fatal(scalo::TransportError::Closed),
        ] {
            let (_, status) = released(result, 0);
            assert_eq!(status, DeliveryStatus::Delivered);
        }
    }

    /// The `message.timeout.ms` the bus sink's producer is built with.
    fn delivery_timeout(config: &Config) -> Option<String> {
        producer_config(config)
            .librdkafka_overrides
            .get("message.timeout.ms")
            .cloned()
    }

    /// A delivery report after the hold is spent comes back to a sender that
    /// was already told to retry, so a held Push caps the producer's timeout.
    #[test]
    fn a_held_push_caps_the_producer_delivery_timeout_inside_the_hold() {
        let mut config = Config::default();
        config.sink.topic = "out".to_string();
        assert_eq!(
            delivery_timeout(&config).as_deref(),
            Some("300000"),
            "the bus source holds no Push, so the configured timeout stands"
        );

        config.source.transport = crate::config::Transport::Direct;
        assert_eq!(
            delivery_timeout(&config),
            Some(next_hop_send_timeout_ms().to_string())
        );
        assert!(u128::from(next_hop_send_timeout_ms()) < push_max_hold().as_millis());

        config.sink.message_timeout_ms = 5_000;
        assert_eq!(
            delivery_timeout(&config).as_deref(),
            Some("5000"),
            "a shorter configured timeout is kept"
        );

        config.sink.message_timeout_ms = 300_000;
        config.source.acknowledgements = scalo::transport::AcknowledgementsConfig::new(false);
        assert_eq!(
            delivery_timeout(&config).as_deref(),
            Some("300000"),
            "a source answered at receipt holds nothing"
        );

        config.source.acknowledgements = scalo::transport::AcknowledgementsConfig::new(true);
        for (key, kept) in [
            ("message.timeout.ms", Some("60000")),
            ("delivery.timeout.ms", None),
        ] {
            config.sink.librdkafka_options =
                std::iter::once((key.to_string(), "60000".to_string())).collect();
            assert_eq!(
                delivery_timeout(&config).as_deref(),
                kept,
                "{key}: an explicit librdkafka setting is the operator's"
            );
            assert_eq!(
                producer_config(&config).librdkafka_overrides[key],
                "60000",
                "{key}"
            );
        }
    }

    use std::time::Duration;

    use scalo::metrics::MetricsManager;
    use scalo::transport::{MemoryConfig, MemoryTransport};
    use scalo::worker::WorkerPoolConfig;
    use scalo::worker::engine::BatchProcessingConfig;

    use crate::metrics::capture::Capture;

    /// `n` JSON records a passthrough program keeps.
    fn json_records(n: usize) -> Vec<Record> {
        (0..n)
            .map(|i| Record {
                payload: Bytes::from(format!(r#"{{"id":{i}}}"#)),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
            .collect()
    }

    /// The platform and app metric groups both name `records_received_total`,
    /// and one name with no labels is one series.
    #[test]
    fn a_received_record_is_counted_once() {
        let capture = Capture::default();
        let manager = MetricsManager::new("test_received_once");
        let program = crate::engine::compiler::compile_vrl(".", None)
            .expect("VRL compile")
            .program;
        let sink_topic: Arc<str> = Arc::from("out");

        let out = metrics::with_local_recorder(&capture, || {
            let m = TransformMetrics::new(&manager, "0.1.0", "ffff");
            transform_records(
                json_records(3),
                &program,
                Scale::default(),
                &sink_topic,
                &m,
                None,
            )
            .0
        });

        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|r| r.key.as_deref() == Some("out")));
        assert_eq!(
            capture.counter("records_received_total", &[]),
            Some(3),
            "three records received must count three"
        );
    }

    /// An empty key would dead-letter a rejected record to a topic named after
    /// the suffix alone.
    #[test]
    fn a_record_has_no_key_without_a_sink_topic() {
        let program = crate::engine::compiler::compile_vrl(".", None)
            .expect("VRL compile")
            .program;
        let metrics = TransformMetrics::default();

        let out = transform_records(
            json_records(3),
            &program,
            Scale::default(),
            &Arc::from(""),
            &metrics,
            None,
        )
        .0;

        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|r| r.key.is_none()));
    }

    /// A pool that starts with every thread open, four where the host has them.
    fn pool_of_four() -> Arc<AdaptiveWorkerPool> {
        let threads = std::thread::available_parallelism().map_or(1, |own| own.get().min(4));
        Arc::new(AdaptiveWorkerPool::new(scalo::worker::WorkerPoolConfig {
            min_threads: threads,
            max_threads: threads,
            ..Default::default()
        }))
    }

    /// `run_block` gives each record's result in order. Short records run
    /// together, and no other record starts or ends while a long one runs.
    #[test]
    fn a_long_record_runs_by_itself_and_short_ones_run_together() {
        const LONG: usize = 64 << 10;
        let pool = pool_of_four();
        let lengths: [fn(usize) -> usize; 2] =
            [|_| LONG - 1, |i| if i % 3 == 0 { LONG } else { LONG - 1 }];
        for length in lengths {
            let records = (0..16)
                .map(|index| Input {
                    index,
                    payload: Bytes::from(vec![b'a'; length(index)]),
                    key: None,
                })
                .collect();
            let started = AtomicU64::new(0);
            let running = AtomicU64::new(0);
            // One thread has no second record to wait for.
            let met = AtomicBool::new(pool.target_threads() == 1);
            let results = run_block(records, Some(&pool), |input| {
                let others = running.fetch_add(1, Ordering::SeqCst);
                let before = started.fetch_add(1, Ordering::SeqCst);
                let long = input.payload.len() >= LONG;
                if long {
                    std::thread::sleep(Duration::from_millis(2));
                } else {
                    met.fetch_or(others > 0, Ordering::SeqCst);
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while !met.load(Ordering::SeqCst) && Instant::now() < deadline {
                        std::thread::yield_now();
                    }
                }
                let joined = started.load(Ordering::SeqCst) - before - 1;
                running.fetch_sub(1, Ordering::SeqCst);
                let alone = others + joined == 0 && pool.active_threads() == 1;
                (input.index, long && !alone)
            });
            let want: Vec<_> = (0..16).map(|index| (index, false)).collect();
            assert_eq!(results, want);
            assert!(met.into_inner(), "no two short records ran together");
        }
    }

    #[test]
    fn each_phase_records_one_time_for_a_block() {
        let program = crate::engine::compiler::compile_vrl(".n = 1", None)
            .expect("VRL compile")
            .program;
        let capture = Capture::default();
        let manager = MetricsManager::new("test_phase_times");
        let sent = metrics::with_local_recorder(&capture, || {
            let metrics = TransformMetrics::new(&manager, "0.1.0", "ffff");
            let (scale, topic) = (Scale::default(), Arc::from(""));
            let records = json_records(8);
            let (out, _) = transform_records(records, &program, scale, &topic, &metrics, None);
            out.len()
        });
        assert_eq!(sent, 8);
        for phase in ["deserialise", "execute", "serialise"] {
            let took = capture.histogram(&format!("{phase}_duration_seconds"));
            assert_eq!(took.len(), 1, "{phase}: {took:?}");
            assert!(took[0] > 0.0, "{phase}: {took:?}");
        }
    }

    /// A block holds one record's values at a time. The test has its process to
    /// itself under nextest, so its peak is this block's.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_block_never_holds_every_records_values() {
        const RECORDS: usize = 16;
        const EACH: usize = 250_000;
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
        let program = crate::engine::compiler::compile_vrl(".n = 1", None)
            .expect("VRL compile")
            .program;
        let payload = Bytes::from(format!(r#"{{"list":[{}]}}"#, vec!["0"; EACH].join(",")));
        let mut records = json_records(RECORDS);
        for record in &mut records {
            record.payload = payload.clone();
        }
        let metrics = TransformMetrics::default();
        let (scale, topic) = (Scale::default(), Arc::from(""));
        let before = peak();
        let (out, _) = transform_records(records, &program, scale, &topic, &metrics, None);
        let grown = peak() - before;
        assert_eq!(out.len(), RECORDS);
        let every = RECORDS * EACH * size_of::<Value>();
        assert!(grown < every / 2, "grew {grown} of {every} bytes");
    }

    #[test]
    fn a_block_of_long_and_short_records_on_a_pool_keeps_its_order() {
        let program = crate::engine::compiler::compile_vrl(".seen = true", None)
            .expect("VRL compile")
            .program;
        let metrics = TransformMetrics::default();
        let pool = pool_of_four();
        let long = "a".repeat(ALONE_BYTES);
        let records: Vec<Record> = json_records(8)
            .into_iter()
            .enumerate()
            .map(|(id, mut record)| {
                let text = if id % 2 == 0 { long.as_str() } else { "" };
                record.payload = Bytes::from(format!(r#"{{"id":{id},"v":"{text}"}}"#));
                record
            })
            .collect();

        let (out, dead) = transform_records(
            records,
            &program,
            Scale::default(),
            &Arc::from(""),
            &metrics,
            Some(&pool),
        );

        assert!(dead.is_empty());
        let ids: Vec<Value> = out
            .iter()
            .map(|r| deserialize_event(&r.payload).unwrap().as_object().unwrap()["id"].clone())
            .collect();
        assert_eq!(ids, (0..8).map(Value::from).collect::<Vec<_>>());
    }

    #[test]
    fn the_loop_guard_the_page_gives_dead_letters_the_record_it_refuses() {
        let page =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/reference/limits.md");
        let page = std::fs::read_to_string(page).expect("read docs/reference/limits.md");
        let guard = page
            .split_once("Check the number first")
            .and_then(|(_, rest)| rest.split_once("```vrl\n"))
            .and_then(|(_, rest)| rest.split_once("\n```"))
            .expect("the page gives a guard")
            .0;
        let program = crate::engine::compiler::compile_vrl(guard, None)
            .expect("VRL compile")
            .program;
        let records = [3, 101]
            .into_iter()
            .map(|count| Record {
                payload: Bytes::from(format!(r#"{{"count":{count}}}"#)),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
            .collect();

        let (out, dead) = transform_records(
            records,
            &program,
            Scale::default(),
            &Arc::from(""),
            &TransformMetrics::default(),
            None,
        );

        assert_eq!(out.len(), 1);
        assert_eq!(dead.len(), 1, "the refused record is a dead letter");
    }

    /// JSON records carrying `keep`, for a program that aborts the rest.
    fn keep_records(keep: &[bool]) -> Vec<Record> {
        keep.iter()
            .enumerate()
            .map(|(i, keep)| Record {
                payload: Bytes::from(format!(r#"{{"id":{i},"keep":{keep}}}"#)),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
            .collect()
    }

    /// A program that aborts every record not marked `keep`.
    fn abort_unkept() -> Program {
        crate::engine::compiler::compile_vrl("if .keep != true { abort }", None)
            .expect("VRL compile")
            .program
    }

    /// The marker carries exactly the records the program aborted, and never
    /// reaches the records the sink sends.
    #[test]
    fn a_block_counts_the_records_the_program_aborted() {
        let program = abort_unkept();
        let metrics = TransformMetrics::default();
        let sink_topic: Arc<str> = Arc::from("out");
        let block = |keep: &[bool]| {
            let (out, dead) = transform_block(
                keep_records(keep),
                &program,
                Scale::default(),
                &sink_topic,
                &metrics,
                None,
            );
            assert!(dead.is_empty(), "an abort is no dead letter: {dead:?}");
            (out.len(), split_dropped(&out))
        };

        let (len, (send, dropped)) = block(&[true, false, true, false]);
        assert_eq!((len, send.len(), dropped), (3, 2, 2));
        assert!(
            send.iter()
                .all(|r| r.headers.is_empty() && !r.payload.is_empty())
        );

        let (len, (send, dropped)) = block(&[false, false]);
        assert_eq!(
            (len, send.len(), dropped),
            (1, 0, 2),
            "an all-dropped block still carries its marker to the sink"
        );

        let (len, (send, dropped)) = block(&[true, true]);
        assert_eq!(
            (len, send.len(), dropped),
            (2, 2, 0),
            "nothing removed, no marker"
        );
    }

    use super::test_ports as ports;

    /// Records VRL removes release their Push `Dropped`, never `Delivered`,
    /// whether some of the request survives or none of it does.
    #[test]
    fn records_vrl_removes_release_their_push_dropped() {
        let capture = Capture::default();
        let sent = metrics::with_local_recorder(&capture, || {
            this_thread_runtime().block_on(async {
                let memory_guard =
                    Arc::new(MemoryGuard::new(scalo::memory::MemoryGuardConfig::default()));
                let mut bound = None;
                for _ in 0..20 {
                    let port = ports::free_port();
                    let mut config = Config::default();
                    config.source.transport = crate::config::Transport::Direct;
                    config.source.listen = format!("127.0.0.1:{port}");
                    if let Ok(listener) = start_push_listener(&config, None, &memory_guard).await {
                        bound = Some((port, listener));
                        break;
                    }
                }
                let (port, listener) = bound.expect("a Push listener on a free port");
                let pusher =
                    GrpcTransport::new(&GrpcConfig::client(&format!("http://127.0.0.1:{port}")))
                        .await
                        .expect("push client");
                let sink = MemoryTransport::new(&MemoryConfig {
                    buffer_size: 16,
                    recv_timeout_ms: 10,
                    ..MemoryConfig::default()
                })
                .expect("memory sink");
                let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
                    min_threads: 1,
                    max_threads: 1,
                    ..Default::default()
                }));
                let engine = BatchEngine::with_pool(pool, BatchProcessingConfig::default());
                let shutdown = CancellationToken::new();
                let transform_metrics = Arc::new(TransformMetrics::default());

                let run = run_governed_pipeline(
                    &engine,
                    &listener,
                    &sink,
                    Arc::new(abort_unkept()),
                    &transform_metrics,
                    Arc::new(AtomicBool::new(false)),
                    shutdown.clone(),
                    None,
                    "out".to_string(),
                );
                let push = async {
                    // Each request is answered only once its records are released.
                    for keep in [&[true, false][..], &[false, false], &[true]] {
                        let answer = pusher.send_batch(&keep_records(keep)).await;
                        assert!(matches!(answer, SendResult::Ok), "{keep:?}: {answer:?}");
                    }
                    let sent = scalo::transport::TransportReceiver::recv(&sink, 16)
                        .await
                        .expect("sink recv")
                        .records;
                    shutdown.cancel();
                    sent
                };
                let (result, sent) = tokio::join!(run, push);
                drop(engine);
                result.expect("pipeline");
                sent
            })
        });

        let released = |outcome| {
            capture.counter(
                "transport_ack_released_total",
                &[("transport", "grpc"), ("outcome", outcome)],
            )
        };
        assert_eq!(
            released("dropped"),
            Some(2),
            "the two requests VRL cut into"
        );
        assert_eq!(released("delivered"), Some(1), "the request VRL kept whole");
        assert_eq!(sent.len(), 2, "only the kept records are sent");
        assert!(
            sent.iter()
                .all(|r| r.headers.is_empty() && !r.payload.is_empty()),
            "the marker never reaches the sink's wire"
        );
    }

    /// A runtime whose tasks all run on this thread, so a local recorder sees them.
    fn this_thread_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    /// Run three records from a memory source through the pipeline into `sink`,
    /// returning once the sink has delivered all three.
    async fn deliver_three<S: TransportSender>(
        manager: &MetricsManager,
        capture: &Capture,
        sink: &S,
    ) {
        let source = MemoryTransport::new(&MemoryConfig {
            buffer_size: 16,
            recv_timeout_ms: 10,
            ..MemoryConfig::default()
        })
        .expect("memory source");
        for record in json_records(3) {
            let sent = source.send("in", record.payload).await;
            assert!(matches!(sent, SendResult::Ok), "{sent:?}");
        }

        let pool = Arc::new(AdaptiveWorkerPool::new(WorkerPoolConfig {
            min_threads: 1,
            max_threads: 1,
            ..Default::default()
        }));
        let engine = BatchEngine::with_pool(pool, BatchProcessingConfig::default());
        let program = Arc::new(
            crate::engine::compiler::compile_vrl(".", None)
                .expect("VRL compile")
                .program,
        );
        let metrics = Arc::new(TransformMetrics::new(manager, "0.1.0", "ffff"));
        let shutdown = CancellationToken::new();

        let run = run_governed_pipeline(
            &engine,
            &source,
            sink,
            program,
            &metrics,
            Arc::new(AtomicBool::new(false)),
            shutdown.clone(),
            None,
            "out".to_string(),
        );
        let watch = async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while capture.counter("records_delivered_total", &[]) != Some(3) {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the sink never delivered the three records"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            shutdown.cancel();
        };
        let (result, ()) = tokio::join!(run, watch);
        drop(engine);
        result.expect("pipeline");
    }

    /// The sink's metrics name the transport the records went over, and no
    /// series claims one they did not.
    fn assert_sink_metered_as(capture: &Capture, backend: &str) {
        for label in ["transport", "backend"] {
            assert_eq!(
                capture.series_labelled(label, "kafka"),
                Vec::<String>::new(),
                "no record went over Kafka, so no series may say {label}=kafka"
            );
        }
        assert!(
            capture.has_histogram("sink_duration_seconds", &[("backend", backend)]),
            "sink_duration_seconds must carry backend={backend}"
        );
    }

    #[test]
    fn a_grpc_sink_is_metered_as_grpc() {
        let capture = Capture::default();
        let manager = MetricsManager::new("test_grpc_sink");

        metrics::with_local_recorder(&capture, || {
            this_thread_runtime().block_on(async {
                // The downstream stage, the loader on a real deployment.
                let downstream = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0"))
                    .await
                    .expect("downstream listener");
                let addr = downstream.local_addr().expect("bound address");
                let sink = AnySender::Grpc(
                    GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
                        .await
                        .expect("sink client"),
                );
                deliver_three(&manager, &capture, &sink).await;
                // The listener has to outlive the sends it answers.
                drop(downstream);
            });
        });

        assert_sink_metered_as(&capture, "grpc");
    }

    #[test]
    fn a_memory_sink_is_metered_as_memory() {
        let capture = Capture::default();
        let manager = MetricsManager::new("test_memory_sink");

        metrics::with_local_recorder(&capture, || {
            this_thread_runtime().block_on(async {
                let sink = MemoryTransport::new(&MemoryConfig {
                    buffer_size: 16,
                    ..MemoryConfig::default()
                })
                .expect("memory sink");
                deliver_three(&manager, &capture, &sink).await;
            });
        });

        assert_sink_metered_as(&capture, "memory");
    }

    // ---- rejected input and the security log ----

    /// Every event on the `security` target, rendered as `field=value` pairs.
    #[derive(Clone, Default)]
    struct SecurityLines(Arc<std::sync::Mutex<Vec<String>>>);

    impl SecurityLines {
        fn lines(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// Appends each field of an event to a line.
    struct Render<'a>(&'a mut String);

    impl tracing::field::Visit for Render<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, "{}={value:?} ", field.name());
        }
    }

    impl tracing::Subscriber for SecurityLines {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() == "security" {
                let mut line = String::new();
                event.record(&mut Render(&mut line));
                self.0.lock().unwrap().push(line);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// A flood of rejected records writes one security line per reason, with
    /// nothing from the records in it, while `records_error_total` counts every
    /// one of them.
    #[test]
    fn rejected_records_log_once_per_reason_and_count_every_one() {
        const REJECTED: usize = 200;
        const OVER_LIMIT: usize = 2;
        const QUOTED: &str = "quoted-from-the-record";

        let program = crate::engine::compiler::compile_vrl(".n = to_int!(.s)", None)
            .expect("VRL compile")
            .program;
        let record = |payload: String| Record {
            payload: Bytes::from(payload),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        let mut records = Vec::with_capacity(2 * REJECTED);
        for i in 0..REJECTED {
            // Not JSON, then JSON the program fails on.
            records.push(record(format!("{QUOTED}-{i}")));
            records.push(record(format!(r#"{{"s":"{QUOTED}-{i}"}}"#)));
        }
        let zeros = format!("[{}]", vec!["0"; Scale::default().values()].join(","));
        records.extend(vec![record(zeros); OVER_LIMIT]);

        let capture = Capture::default();
        let security = SecurityLines::default();
        let transform_metrics = TransformMetrics::default();
        let sink_topic: Arc<str> = Arc::from("out");
        let (out, dead) = tracing::subscriber::with_default(security.clone(), || {
            metrics::with_local_recorder(&capture, || {
                transform_records(
                    records,
                    &program,
                    Scale::default(),
                    &sink_topic,
                    &transform_metrics,
                    None,
                )
            })
        });

        assert!(out.is_empty(), "every record was rejected");
        assert_eq!(
            dead.len(),
            2 * REJECTED + OVER_LIMIT,
            "and every one is a dead letter"
        );
        let lines = security.lines();
        assert_eq!(lines.len(), 3, "one security line per reason: {lines:#?}");
        assert!(
            lines.iter().all(|line| !line.contains(QUOTED)),
            "a security line quoted a record: {lines:#?}"
        );
        for (stage, reason, rejected) in [
            ("deserialise", "payload_not_json", REJECTED),
            ("value_limit", "payload_over_value_limit", OVER_LIMIT),
            ("transform", "vrl_runtime_error", REJECTED),
        ] {
            assert_eq!(
                capture.counter("records_error_total", &[("stage", stage)]),
                Some(rejected as u64),
                "records_error_total{{stage={stage}}} must count every rejection"
            );
            assert!(
                lines.iter().any(|line| line.contains(reason)),
                "no security line names {reason}: {lines:#?}"
            );
        }
    }

    // ---- nesting depth ----

    /// The stack a Tokio worker or worker-pool thread gets by default.
    const WORKER_STACK: usize = 2 * 1024 * 1024;

    /// A stack that holds the 254 levels the parse accepts, whose frames
    /// overflow 2 MiB near 128 levels in a debug build.
    const BOUND_STACK: usize = if cfg!(debug_assertions) {
        32 * 1024 * 1024
    } else {
        WORKER_STACK
    };

    /// Run `test` on a thread with `stack` bytes of stack, and fail unless it returns.
    fn on_stack(stack: usize, test: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(stack)
            .spawn(test)
            .expect("spawn the transform thread")
            .join()
            .expect("the transform thread must return");
    }

    fn nested_array(depth: usize) -> Vec<u8> {
        format!("{}1{}", "[".repeat(depth), "]".repeat(depth)).into_bytes()
    }

    fn nested_object(depth: usize) -> Vec<u8> {
        format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth)).into_bytes()
    }

    /// sonic-rs's serde path refuses nesting past 254 levels with an error, so
    /// a record nested far deeper is refused as not JSON, never recursed into.
    #[test]
    fn a_deeply_nested_payload_is_refused_as_not_json() {
        on_stack(BOUND_STACK, || {
            // Deep, and within the value limit, so the nesting is what refuses it.
            for depth in [20_000, 80_000] {
                for payload in [nested_array(depth), nested_object(depth)] {
                    let refused = deserialize_event(&payload)
                        .expect_err("a record nested this deep must be refused");
                    let message = refused.to_string();
                    assert!(
                        message.contains("payload is not JSON") && message.contains("nesting"),
                        "depth {depth}: {message}"
                    );
                }
            }
        });
    }

    #[test]
    fn the_parse_takes_254_levels_and_refuses_255() {
        on_stack(BOUND_STACK, || {
            for nested in [nested_array, nested_object] {
                assert!(deserialize_event(&nested(254)).is_ok());
                assert!(deserialize_event(&nested(255)).is_err());
            }
        });
    }

    /// A deep record is counted on the deserialise error and dead-lettered, and
    /// the rest of its block is transformed.
    #[test]
    fn a_deeply_nested_record_is_dead_lettered_and_the_rest_transformed() {
        on_stack(BOUND_STACK, || {
            let capture = Capture::default();
            let program = crate::engine::compiler::compile_vrl(".ok = true", None)
                .expect("VRL compile")
                .program;
            let sink_topic: Arc<str> = Arc::from("out");
            let mut records = json_records(2);
            for payload in [nested_object(20_000), nested_array(100_000)] {
                records.insert(
                    1,
                    Record {
                        payload: Bytes::from(payload),
                        key: None,
                        headers: Vec::new(),
                        metadata: RecordMeta {
                            timestamp_ms: None,
                            format: PayloadFormat::Json,
                        },
                    },
                );
            }

            let (out, dead) = metrics::with_local_recorder(&capture, || {
                transform_records(
                    records,
                    &program,
                    Scale::default(),
                    &sink_topic,
                    &TransformMetrics::default(),
                    None,
                )
            });
            assert_eq!(dead.len(), 2);

            let ids: Vec<Value> = out
                .iter()
                .map(|r| deserialize_event(&r.payload).unwrap().as_object().unwrap()["id"].clone())
                .collect();
            assert_eq!(ids, vec![Value::from(0), Value::from(1)]);
            assert_eq!(
                capture.counter("records_error_total", &[("stage", "deserialise")]),
                Some(2)
            );
        });
    }
}
