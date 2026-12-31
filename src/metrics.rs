// Project:   dfe-transform-vrl
// File:      src/metrics.rs
// Purpose:   Standardised DFE metrics via scalo MetricsManager + metric groups
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Prometheus metrics using the DFE metrics standard.
//!
//! Three layers:
//! - **Layer 1 (`ServiceMetrics`):** Platform-wide metrics (records, transport, scaling)
//! - **Layer 2 (`metrics::groups`):** Common metric groups (`AppMetrics`, `SinkMetrics`, etc.)
//! - **Layer 3 (app-specific):** metrics unique to this service
//!
//! Metric names are emitted BARE, and scraped bare: the runtime's
//! `MetricsManager` namespace is empty unless `metrics.namespace` is set, and
//! then the global recorder's prefix layer prepends it ONCE. App code MUST
//! pass bare segment names (e.g. `records_error_total`) or a set namespace
//! would double up. Per-app differentiation in the platform is by LABEL
//! (Prometheus job/pod), never the metric name.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use scalo::logger::{log_debounced, security};
use scalo::memory::MemoryGuard;
use scalo::metrics::groups::{AppMetrics, BackpressureMetrics, EnrichmentMetrics, SinkMetrics};
use scalo::metrics::{MetricsManager, ServiceMetrics};
use scalo::scaling::ScalingPressure;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// How often the memory gauges and the scaling memory gate are refreshed from
/// the memory guard.
const MEMORY_GAUGE_INTERVAL: Duration = Duration::from_secs(1);

/// Shortest gap between two security-log lines for one rejection reason.
const REJECTION_LOG_INTERVAL_MS: u64 = 10_000;

/// One reason a record is rejected as input, written to the security log at
/// most once per [`REJECTION_LOG_INTERVAL_MS`].
///
/// The reason is a fixed name rather than the error text, because a parse or
/// VRL error can quote the record. `records_error_total` carries every rejection.
struct RejectionLog {
    action: &'static str,
    reason: &'static str,
    last_logged_ms: AtomicU64,
}

impl RejectionLog {
    const fn new(action: &'static str, reason: &'static str) -> Self {
        Self {
            action,
            reason,
            last_logged_ms: AtomicU64::new(0),
        }
    }

    fn report(&self) {
        if log_debounced(&self.last_logged_ms, REJECTION_LOG_INTERVAL_MS) {
            security::input_validation_failure(self.action, self.reason, None);
        }
    }
}

/// All metrics for the transform pipeline, organised by layer.
pub struct TransformMetrics {
    // Layer 1: Platform standard
    pub dfe: Option<ServiceMetrics>,

    // Layer 2: Common metric groups
    pub app: Option<AppMetrics>,
    pub sink: Option<SinkMetrics>,
    pub backpressure: Option<BackpressureMetrics>,
    pub enrichment: Option<EnrichmentMetrics>,

    // Layer 3: App-specific
    pub execute_duration: metrics::Histogram,
    pub deserialise_duration: metrics::Histogram,
    pub serialise_duration: metrics::Histogram,
    pub records_format: metrics::Counter,
    pub abort_total: metrics::Counter,
    pub batch_size: metrics::Histogram,
    pub enrichment_table_rows: metrics::Gauge,
    pub enrichment_reload_total: metrics::Counter,
    pub enrichment_reload_duration: metrics::Histogram,
    pub enrichment_last_reload_timestamp: metrics::Gauge,

    // Security-log gates for records rejected as input.
    not_json: RejectionLog,
    over_limit: RejectionLog,
    vrl_failed: RejectionLog,
}

/// The security-log gate for a record that is not JSON.
const fn not_json_log() -> RejectionLog {
    RejectionLog::new("deserialise", "payload_not_json")
}

/// The security-log gate for a record that holds too many JSON values.
const fn over_limit_log() -> RejectionLog {
    RejectionLog::new("deserialise", "payload_over_value_limit")
}

/// The security-log gate for a record the VRL program fails on.
const fn vrl_failed_log() -> RejectionLog {
    RejectionLog::new("vrl_transform", "vrl_runtime_error")
}

impl TransformMetrics {
    /// Create all metrics via the scalo `MetricsManager`.
    ///
    /// Every name registered here is bare. The prefix layer prepends a set
    /// `metrics.namespace` once, and by default there is none.
    pub fn new(manager: &MetricsManager, version: &str, commit: &str) -> Self {
        let dfe = ServiceMetrics::register(manager);

        let app = AppMetrics::new(manager, version, commit);
        let sink = SinkMetrics::new(manager);
        let backpressure = BackpressureMetrics::new(manager);
        let enrichment = EnrichmentMetrics::new(manager);

        Self {
            dfe: Some(dfe),
            app: Some(app),
            sink: Some(sink),
            backpressure: Some(backpressure),
            enrichment: Some(enrichment),

            execute_duration: manager.histogram(
                "execute_duration_seconds",
                "VRL execution time per batch, summed over its records (excluding deser/ser)",
            ),
            deserialise_duration: manager.histogram(
                "deserialise_duration_seconds",
                "Deserialisation time per batch, summed over its records",
            ),
            serialise_duration: manager.histogram(
                "serialise_duration_seconds",
                "Serialisation time per batch, summed over its records",
            ),
            records_format: manager.counter_with_labels(
                "records_format_total",
                "Records received by format",
                &["format"],
                "custom",
            ),
            abort_total: manager.counter("abort_total", "Events dropped by VRL abort"),
            batch_size: manager.histogram("batch_size", "Events per transform batch"),
            enrichment_table_rows: manager.gauge_with_labels(
                "enrichment_table_rows",
                "Rows loaded per enrichment table",
                &["table"],
                "custom",
            ),
            enrichment_reload_total: manager.counter_with_labels(
                "enrichment_reload_total",
                "Enrichment table reload attempts",
                &["table", "result"],
                "custom",
            ),
            enrichment_reload_duration: manager.histogram_with_labels(
                "enrichment_reload_duration_seconds",
                "Enrichment table reload latency",
                &["table"],
                "custom",
                None,
            ),
            enrichment_last_reload_timestamp: manager.gauge_with_labels(
                "enrichment_table_last_reload_timestamp",
                "Unix timestamp of last successful enrichment table reload",
                &["table"],
                "custom",
            ),
            not_json: not_json_log(),
            over_limit: over_limit_log(),
            vrl_failed: vrl_failed_log(),
        }
    }

    /// Count a record that is not JSON, and report it to the security log.
    ///
    /// Each error lands in one `stage` series only. An unlabelled increment as
    /// well would be a second series under the same name, and a `sum()` across
    /// labels would count the error twice.
    #[inline]
    pub fn record_deser_error(&self) {
        // Bare name -- a set `metrics.namespace` is prepended once by the prefix layer.
        metrics::counter!(
            "records_error_total",
            "stage" => "deserialise"
        )
        .increment(1);
        self.not_json.report();
    }

    /// Count a record that holds too many JSON values, and report it to the
    /// security log.
    #[inline]
    pub fn record_over_limit(&self) {
        metrics::counter!(
            "records_error_total",
            "stage" => "value_limit"
        )
        .increment(1);
        self.over_limit.report();
    }

    /// Record a VRL transform error, and report it to the security log.
    #[inline]
    pub fn record_transform_error(&self) {
        metrics::counter!(
            "records_error_total",
            "stage" => "transform"
        )
        .increment(1);
        self.vrl_failed.report();
    }

    /// Record a transformed event that could not be serialised back to JSON.
    #[inline]
    pub fn record_serialise_error(&self) {
        metrics::counter!(
            "records_error_total",
            "stage" => "serialise"
        )
        .increment(1);
    }

    #[inline]
    pub fn record_produce_error(&self) {
        metrics::counter!(
            "records_error_total",
            "stage" => "produce"
        )
        .increment(1);
    }

    /// Record the format of a batch of parsed records.
    #[inline]
    pub fn record_format(&self, format: &str, count: u64) {
        metrics::counter!(
            "records_format_total",
            "format" => format.to_string()
        )
        .increment(count);
    }

    /// Set a table's row count. A table that can't count its rows publishes
    /// no series, because 0 reads as an empty table.
    #[inline]
    #[allow(clippy::cast_precision_loss)]
    pub fn set_enrichment_rows(&self, table: &str, rows: Option<usize>) {
        if let Some(rows) = rows {
            metrics::gauge!(
                "enrichment_table_rows",
                "table" => table.to_string()
            )
            .set(rows as f64);
        }
    }

    /// Record an enrichment table reload attempt (success or failure).
    #[inline]
    pub fn record_enrichment_reload(&self, table: &str, duration_secs: f64, success: bool) {
        let result = if success { "success" } else { "error" };
        metrics::counter!(
            "enrichment_reload_total",
            "table" => table.to_string(),
            "result" => result
        )
        .increment(1);
        metrics::histogram!(
            "enrichment_reload_duration_seconds",
            "table" => table.to_string()
        )
        .record(duration_secs);
        if success {
            metrics::gauge!(
                "enrichment_table_last_reload_timestamp",
                "table" => table.to_string()
            )
            .set(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64(),
            );
        }
    }

    /// Copy the memory guard's usage and limit into the `memory_used_bytes`
    /// and `memory_limit_bytes` gauges.
    #[inline]
    pub fn record_memory(&self, guard: &MemoryGuard) {
        if let Some(ref app) = self.app {
            app.set_memory(guard.current_bytes(), guard.limit_bytes());
        }
    }
}

/// Refresh the memory gauges, and the scaling pressure's memory gate, from
/// `guard` once a second until `shutdown` is cancelled.
///
/// A task of its own because the pipeline's scaling ticker runs only on the
/// bus transport, and both are wanted on the direct transport too. `scaling` is
/// `None` only in a build without scalo's `scaling` feature.
pub fn spawn_memory_feed_task(
    transform_metrics: Arc<TransformMetrics>,
    scaling: Option<Arc<ScalingPressure>>,
    guard: Arc<MemoryGuard>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(MEMORY_GAUGE_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = tick.tick() => {
                    transform_metrics.record_memory(&guard);
                    if let Some(scaling) = &scaling {
                        scaling.set_memory(guard.current_bytes(), guard.limit_bytes());
                    }
                }
            }
        }
    })
}

impl Default for TransformMetrics {
    /// Default for tests -- no `ServiceMetrics` or groups (no global recorder
    /// installed). Bare names match the `new()` registration path.
    fn default() -> Self {
        Self {
            dfe: None,
            app: None,
            sink: None,
            backpressure: None,
            enrichment: None,
            execute_duration: metrics::histogram!("execute_duration_seconds"),
            deserialise_duration: metrics::histogram!("deserialise_duration_seconds"),
            serialise_duration: metrics::histogram!("serialise_duration_seconds"),
            records_format: metrics::counter!("records_format_total"),
            abort_total: metrics::counter!("abort_total"),
            batch_size: metrics::histogram!("batch_size"),
            enrichment_table_rows: metrics::gauge!("enrichment_table_rows"),
            enrichment_reload_total: metrics::counter!("enrichment_reload_total"),
            enrichment_reload_duration: metrics::histogram!("enrichment_reload_duration_seconds"),
            enrichment_last_reload_timestamp: metrics::gauge!(
                "enrichment_table_last_reload_timestamp"
            ),
            not_json: not_json_log(),
            over_limit: over_limit_log(),
            vrl_failed: vrl_failed_log(),
        }
    }
}

/// A recorder for tests that reads back what production code wrote, which
/// scalo's write-only metric handles cannot.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod capture {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    /// Every counter by its name and labels, as a Prometheus series is keyed,
    /// every gauge's last value by name, and every value a histogram took.
    #[derive(Default)]
    pub struct Capture {
        counters: Mutex<HashMap<metrics::Key, Arc<AtomicU64>>>,
        gauges: Mutex<HashMap<String, Arc<AtomicU64>>>,
        histograms: Mutex<HashMap<metrics::Key, Arc<Samples>>>,
    }

    /// The values one histogram series took, in order.
    #[derive(Default)]
    struct Samples(Mutex<Vec<f64>>);

    impl metrics::HistogramFn for Samples {
        fn record(&self, value: f64) {
            self.0.lock().unwrap().push(value);
        }
    }

    /// The labels of `key` as owned pairs, sorted.
    fn labels_of(key: &metrics::Key) -> Vec<(String, String)> {
        let mut labels: Vec<(String, String)> = key
            .labels()
            .map(|l| (l.key().to_string(), l.value().to_string()))
            .collect();
        labels.sort();
        labels
    }

    /// Whether `key` is `name` carrying exactly `labels`.
    fn is_series(key: &metrics::Key, name: &str, labels: &[(&str, &str)]) -> bool {
        let mut want: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        want.sort();
        key.name() == name && labels_of(key) == want
    }

    impl Capture {
        /// Last value of the gauge `name`.
        pub fn gauge(&self, name: &str) -> Option<f64> {
            self.gauges
                .lock()
                .unwrap()
                .get(name)
                .map(|g| f64::from_bits(g.load(Ordering::Acquire)))
        }

        /// Value of the counter series `name` with exactly `labels`.
        pub fn counter(&self, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
            self.counters
                .lock()
                .unwrap()
                .iter()
                .find(|(key, _)| is_series(key, name, labels))
                .map(|(_, cell)| cell.load(Ordering::Acquire))
        }

        /// Sum of the counter `name` across every label set, as a `sum()` over
        /// the name reads it.
        pub fn counter_total(&self, name: &str) -> u64 {
            self.counters
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.name() == name)
                .map(|(_, cell)| cell.load(Ordering::Acquire))
                .sum()
        }

        /// The values the unlabelled histogram `name` took.
        pub fn histogram(&self, name: &str) -> Vec<f64> {
            self.histograms
                .lock()
                .unwrap()
                .iter()
                .find(|(key, _)| is_series(key, name, &[]))
                .map_or_else(Vec::new, |(_, samples)| samples.0.lock().unwrap().clone())
        }

        /// Whether the histogram series `name` with exactly `labels` was registered.
        pub fn has_histogram(&self, name: &str, labels: &[(&str, &str)]) -> bool {
            self.histograms
                .lock()
                .unwrap()
                .keys()
                .any(|key| is_series(key, name, labels))
        }

        /// Every counter and histogram series carrying `label` = `value`.
        pub fn series_labelled(&self, label: &str, value: &str) -> Vec<String> {
            let counters = self.counters.lock().unwrap();
            let histograms = self.histograms.lock().unwrap();
            counters
                .keys()
                .chain(histograms.keys())
                .filter(|key| labels_of(key).iter().any(|(k, v)| k == label && v == value))
                .map(|key| key.name().to_string())
                .collect()
        }
    }

    impl metrics::Recorder for Capture {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            let cell = Arc::clone(
                self.counters
                    .lock()
                    .unwrap()
                    .entry(key.clone())
                    .or_default(),
            );
            metrics::Counter::from_arc(cell)
        }

        fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            let cell = Arc::clone(
                self.gauges
                    .lock()
                    .unwrap()
                    .entry(key.name().to_string())
                    .or_default(),
            );
            metrics::Gauge::from_arc(cell)
        }

        fn register_histogram(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            let samples = Arc::clone(
                self.histograms
                    .lock()
                    .unwrap()
                    .entry(key.clone())
                    .or_default(),
            );
            metrics::Histogram::from_arc(samples)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::capture::Capture;
    use super::*;

    use scalo::memory::{MemoryGuardConfig, UsageSource};
    use scalo::scaling::ScalingPressureConfig;

    const FIXTURE_USED_BYTES: u64 = 123_456_789;
    const FIXTURE_LIMIT_BYTES: u64 = 1 << 30;

    /// Transform metrics whose gauges land in `capture`, plus a guard reading a
    /// fixture cgroup that reports [`FIXTURE_USED_BYTES`] in use.
    fn captured_metrics_and_guard(
        capture: &Capture,
        namespace: &str,
    ) -> (TransformMetrics, MemoryGuard, tempfile::TempDir) {
        let manager = MetricsManager::new(namespace);
        let m = metrics::with_local_recorder(capture, || {
            TransformMetrics::new(&manager, "0.1.0", "eeee")
        });
        let cgroup = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            cgroup.path().join("memory.current"),
            format!("{FIXTURE_USED_BYTES}\n"),
        )
        .expect("write memory.current");
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: FIXTURE_LIMIT_BYTES,
                ..MemoryGuardConfig::default()
            },
            UsageSource::CgroupV2(cgroup.path().to_path_buf()),
        );
        (m, guard, cgroup)
    }

    #[test]
    fn record_memory_writes_the_guard_reading_to_the_app_gauges() {
        let capture = Capture::default();
        let (m, guard, _cgroup) = captured_metrics_and_guard(&capture, "test_record_memory");
        assert_eq!(capture.gauge("memory_used_bytes"), Some(0.0));

        m.record_memory(&guard);

        assert_eq!(
            capture.gauge("memory_used_bytes"),
            Some(123_456_789.0),
            "memory_used_bytes must carry the guard's current_bytes"
        );
        assert_eq!(
            capture.gauge("memory_limit_bytes"),
            Some(1_073_741_824.0),
            "memory_limit_bytes must carry the guard's limit_bytes"
        );
    }

    #[tokio::test]
    async fn memory_feed_task_writes_the_gauges_and_stops_on_shutdown() {
        let capture = Capture::default();
        let (m, guard, _cgroup) = captured_metrics_and_guard(&capture, "test_memory_gauge_task");
        let shutdown = CancellationToken::new();
        let task = spawn_memory_feed_task(Arc::new(m), None, Arc::new(guard), shutdown.clone());

        // The interval's first tick fires at once. Allow a loaded host 5s.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while capture.gauge("memory_used_bytes") != Some(123_456_789.0) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the task never wrote memory_used_bytes"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the task must stop once shutdown is cancelled")
            .expect("the task must not panic");
    }

    /// Without a feed the memory gate reads 0 in use, so a pod near its limit
    /// reports no pressure and KEDA never scales it up before the OOM kill.
    #[tokio::test]
    async fn memory_feed_task_feeds_the_scaling_memory_gate() {
        let cgroup = tempfile::tempdir().expect("tempdir");
        std::fs::write(cgroup.path().join("memory.current"), "900\n")
            .expect("write memory.current");
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1000,
                ..MemoryGuardConfig::default()
            },
            UsageSource::CgroupV2(cgroup.path().to_path_buf()),
        );
        let scaling = Arc::new(ScalingPressure::new(
            ScalingPressureConfig::default(),
            Vec::new(),
        ));
        assert!(
            scaling.calculate() < 100.0,
            "the gate must start open, or the test proves nothing"
        );
        let shutdown = CancellationToken::new();
        let task = spawn_memory_feed_task(
            Arc::new(TransformMetrics::default()),
            Some(Arc::clone(&scaling)),
            Arc::new(guard),
            shutdown.clone(),
        );

        // The interval's first tick fires at once. Allow a loaded host 5s.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if scaling.calculate() >= 100.0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "90% of the limit in use never raised the scaling pressure to 100"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the task must stop once shutdown is cancelled")
            .expect("the task must not panic");
    }

    #[test]
    fn default_does_not_panic() {
        // Verifies TransformMetrics::default() works without a global recorder.
        // This is the test code path -- no MetricsManager installed.
        let m = TransformMetrics::default();
        assert!(m.dfe.is_none());
        assert!(m.app.is_none());
        assert!(m.sink.is_none());
        assert!(m.backpressure.is_none());
        assert!(m.enrichment.is_none());
    }

    #[test]
    fn new_wires_layer1_and_layer2_groups() {
        // Construct a MetricsManager -- exercises the full registration path
        // through Layer 1 (ServiceMetrics), Layer 2 groups, and Layer 3 histograms.
        let manager = MetricsManager::new("test_dfe_transform_vrl");
        let m = TransformMetrics::new(&manager, "0.1.0", "abc1234");

        assert!(m.dfe.is_some());
        assert!(m.app.is_some());
        assert!(m.sink.is_some());
        assert!(m.backpressure.is_some());
        assert!(m.enrichment.is_some());

        let served = manager.render();
        for labelled in ["enrichment_", "records_format_total"] {
            assert!(
                !served
                    .lines()
                    .any(|line| line.starts_with(labelled) && !line.contains('{')),
                "a {labelled} series with no labels is served before anything set it"
            );
        }

        // Layer 3 histograms/counters/gauges must be usable
        m.execute_duration.record(0.01);
        m.deserialise_duration.record(0.005);
        m.serialise_duration.record(0.003);
        m.batch_size.record(1000.0);
        m.abort_total.increment(1);
        m.enrichment_table_rows.set(500.0);
        m.enrichment_reload_total.increment(1);
        m.enrichment_reload_duration.record(0.5);
        m.enrichment_last_reload_timestamp.set(1_234_567_890.0);
    }

    #[test]
    fn an_enrichment_reload_counts_by_table_and_result() {
        let capture = Capture::default();
        metrics::with_local_recorder(&capture, || {
            let m = TransformMetrics::default();
            m.record_enrichment_reload("geo", 0.042, true);
            m.record_enrichment_reload("services", 0.999, false);
        });
        for (table, result) in [("geo", "success"), ("services", "error")] {
            assert_eq!(
                capture.counter(
                    "enrichment_reload_total",
                    &[("table", table), ("result", result)]
                ),
                Some(1),
                "{table}"
            );
        }
    }

    #[test]
    fn a_table_with_no_row_count_publishes_no_rows_series() {
        let m = TransformMetrics::default();
        for (rows, want) in [(None, None), (Some(50), Some(50.0))] {
            let capture = Capture::default();
            metrics::with_local_recorder(&capture, || m.set_enrichment_rows("geo", rows));
            assert_eq!(capture.gauge("enrichment_table_rows"), want);
        }
    }

    #[test]
    fn each_error_counts_once_across_records_error_total() {
        let capture = Capture::default();
        let manager = MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        metrics::with_local_recorder(&capture, || {
            let m = TransformMetrics::new(&manager, "0.1.0", "eeee");
            m.record_deser_error();
            m.record_over_limit();
            m.record_transform_error();
            m.record_serialise_error();
            m.record_produce_error();
        });
        assert_eq!(
            capture.counter_total("records_error_total"),
            5,
            "five errors read as five across every stage"
        );
        for stage in [
            "deserialise",
            "value_limit",
            "transform",
            "serialise",
            "produce",
        ] {
            assert_eq!(
                capture.counter("records_error_total", &[("stage", stage)]),
                Some(1),
                "one {stage} error lands in its stage series"
            );
        }
    }

    #[test]
    fn records_count_by_format() {
        let capture = Capture::default();
        metrics::with_local_recorder(&capture, || {
            TransformMetrics::default().record_format("json", 100);
        });
        assert_eq!(
            capture.counter("records_format_total", &[("format", "json")]),
            Some(100)
        );
    }
}
