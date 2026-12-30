// Project:   dfe-transform-vrl
// File:      src/config/loader.rs
// Purpose:   Configuration structures and loading
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration structures and loading.
//!
//! Big-dial config schema for Kafka source/sink (wrapper-controlled), VRL
//! transform files and enrichment tables. scalo's own sections are not in here:
//! scalo's cascade reads them from the same file.

use std::collections::BTreeMap;

use scalo::SensitiveString;
use scalo::dlq::{DlqConfig, DlqRouting};
use scalo::transport::AcknowledgementsConfig;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::engine::bounded::Scale;

/// SASL authentication for Kafka.
///
/// `password` is a [`SensitiveString`] so every serialise path redacts it by
/// type rather than by a reader's field-name heuristic, and the emitted config
/// schema carries `x-scalo-secret` + `writeOnly` on the field by construction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SaslConfig {
    pub enabled: bool,
    /// SASL mechanism: plain, `scram_sha_256`, `scram_sha_512`, or librdkafka's
    /// `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, in any case.
    pub mechanism: String,
    pub username: String,
    // Skipping an unset password keeps the redaction constant out of the
    // emitted schema: a secret's default is absent, not a placeholder.
    #[serde(skip_serializing_if = "SensitiveString::is_empty")]
    pub password: SensitiveString,
}

impl Default for SaslConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mechanism: "scram_sha_512".to_string(),
            username: String::new(),
            password: SensitiveString::default(),
        }
    }
}

/// A SASL mechanism the Kafka clients authenticate with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    /// Read this config's spelling (`scram_sha_512`) or librdkafka's
    /// (`SCRAM-SHA-512`), in any case, or `None` for a mechanism the transform
    /// cannot authenticate with.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "plain" => Some(Self::Plain),
            "scram_sha_256" => Some(Self::ScramSha256),
            "scram_sha_512" => Some(Self::ScramSha512),
            _ => None,
        }
    }

    /// The name librdkafka takes in `sasl.mechanism`.
    #[must_use]
    pub const fn as_librdkafka(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// TLS configuration for Kafka: `enabled` and `skip_verify` beside scalo's
/// client `tls` section (`profile`, `trust`, `ca_paths`, `client_cert_path`,
/// `client_key_path`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct TlsConfig {
    pub enabled: bool,
    pub skip_verify: bool,
    /// The client TLS section. A private CA is `trust: bundle` with `ca_paths`.
    #[serde(flatten)]
    pub client: scalo::tls_config::ClientTlsConfig,

    /// Removed: `ca_paths` with `trust: bundle`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_ca_cert_file")]
    #[schemars(skip)]
    pub ca_cert_file: scalo::tls_config::Removed,

    /// Removed: `client_cert_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_cert_file")]
    #[schemars(skip)]
    pub cert_file: scalo::tls_config::Removed,

    /// Removed: `client_key_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_key_file")]
    #[schemars(skip)]
    pub key_file: scalo::tls_config::Removed,
}

/// The error for a TLS key the `tls` section replaced. Any value for it fails
/// the load, so a config written for the old shape can't run with its CA or
/// client certificate dropped.
fn removed<E: serde::de::Error>(old: &str, new: &str) -> E {
    E::custom(format!("`{old}` is removed: set {new}"))
}

fn removed_ca_cert_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<scalo::tls_config::Removed, D::Error> {
    Err(removed("ca_cert_file", "ca_paths with trust: bundle"))
}

fn removed_cert_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<scalo::tls_config::Removed, D::Error> {
    Err(removed("cert_file", "client_cert_path"))
}

fn removed_key_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<scalo::tls_config::Removed, D::Error> {
    Err(removed("key_file", "client_key_path"))
}

/// Main configuration.
///
/// ## This struct is the wrapper's half of the `--config` file
///
/// It owns `pipeline`, `source`, `sink`, `transforms`, `vrl`, `enrichment_tables`
/// and `dlq`.
/// scalo's own sections -- `metrics`, `logger`, `memory`, `scaling`,
/// `worker_pool`, `batch_processing`, `self_regulation`, `version_check`,
/// `otel_tracing` --
/// may sit beside them: scalo's cascade reads the same file as its settings
/// layer, and its env layer outranks the file.
///
/// ## Requires pod restart (bound at startup)
///
/// - `pipeline.name` -- the producer's `client.id` and the log fields
/// - `source.*` -- rdkafka consumer: connection, subscription, auth, TLS, buffers
/// - `sink.brokers` -- rdkafka producer connection established at startup
/// - `sink.topic` -- output topic (changing mid-stream risks data loss)
/// - `sink.compression` -- rdkafka `compression.type` set at producer creation
/// - `sink.sasl.*` / `sink.tls.*` -- security protocol set at producer creation
/// - `sink.max_buffer_bytes` -- rdkafka `queue.buffering.max.kbytes` at creation
/// - `sink.librdkafka_options` -- passed to `ClientConfig` at creation
/// - `transforms.*` -- VRL programs compiled at startup, immutable for process lifetime
/// - `vrl.*` -- the limits compiled into the programs
/// - `dlq.*` -- the dead-letter queue is spawned at startup
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    pub pipeline: PipelineConfig,
    pub source: SourceConfig,
    pub sink: SinkConfig,
    pub transforms: TransformConfig,
    pub vrl: VrlConfig,
    #[serde(default)]
    pub enrichment_tables: Vec<EnrichmentTableConfig>,
    /// Where a record goes that no retry can deliver: one that is not JSON,
    /// that the program fails on or that cannot be serialised, and one over the
    /// sink's size ceiling. With a broker in the deployment the default writes to the
    /// `dfe_transform_dlq` topic and falls back to NDJSON files under
    /// `/var/spool/scalo/dlq`, which the deployment contract declares writable.
    /// With both transports `direct` it writes the files alone. A field a `dlq:`
    /// block leaves out keeps this default. With `enabled: false` such a record
    /// is dropped and counted on `pipeline_dead_letters_dropped_total`.
    #[serde(deserialize_with = "dlq_over_defaults")]
    #[schemars(schema_with = "dlq_schema")]
    pub dlq: DlqConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            pipeline: PipelineConfig::default(),
            source: SourceConfig::default(),
            sink: SinkConfig::default(),
            transforms: TransformConfig::default(),
            vrl: VrlConfig::default(),
            enrichment_tables: Vec::new(),
            dlq: dlq_defaults(),
        }
    }
}

/// The topic every DFE transform dead-letters to.
const DLQ_TOPIC: &str = "dfe_transform_dlq";

/// scalo's DLQ defaults with one fixed topic, because its per-destination routing
/// would name a `.dlq` topic after each source topic that nothing creates.
fn dlq_defaults() -> DlqConfig {
    let mut dlq = DlqConfig::default();
    dlq.kafka.routing = DlqRouting::Common;
    dlq.kafka.common_topic = Some(DLQ_TOPIC.to_string());
    dlq
}

/// scalo's `dlq` schema with [`dlq_defaults`] in its nested definitions, which
/// hold scalo's own values for a tool that fills in a partial block.
fn dlq_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let schema = generator.subschema_for::<DlqConfig>();
    let defaults = serde_json::to_value(dlq_defaults()).unwrap_or_default();
    for (definition, values) in [
        ("DlqConfig", &defaults),
        ("KafkaDlqConfig", &defaults["kafka"]),
    ] {
        let Some(properties) = generator
            .definitions_mut()
            .get_mut(definition)
            .and_then(|definition| definition.get_mut("properties"))
        else {
            continue;
        };
        for (name, value) in values.as_object().into_iter().flatten() {
            if let Some(property) = properties.get_mut(name) {
                property["default"] = value.clone();
            }
        }
        if let Some(topic) = properties.get_mut("common_topic") {
            topic["description"] = "The one topic `routing: common` writes, and where a \
                                    record with no topic of its own goes under `per_table`. \
                                    `null` names it `dfe-transform-vrl.dlq`."
                .into();
        }
    }
    schema
}

/// Read a `dlq:` block over [`dlq_defaults`], so a field it leaves out keeps
/// this app's value rather than scalo's.
fn dlq_over_defaults<'de, D>(deserializer: D) -> Result<DlqConfig, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::Error as _;
    let mut merged = dlq_slots().map_err(D::Error::custom)?;
    Overlay(&mut merged).deserialize(deserializer)?;
    if merged["max_payload_bytes"] == UNSET
        && let Some(fields) = merged.as_object_mut()
    {
        fields.remove("max_payload_bytes");
    }
    serde_json::from_value(merged).map_err(D::Error::custom)
}

/// Holds the slot of a limit nobody set, which `null` would turn into one. The
/// NUL keeps it apart from any word in a config file.
const UNSET: &str = "\0unset";

/// [`dlq_defaults`] with a slot for every key, including the one serde leaves
/// out while unset.
fn dlq_slots() -> serde_json::Result<Value> {
    let mut slots = serde_json::to_value(dlq_defaults())?;
    if let Some(fields) = slots.as_object_mut() {
        fields
            .entry("max_payload_bytes")
            .or_insert_with(|| UNSET.into());
    }
    Ok(slots)
}

/// Writes the document being read over the value it holds, key by key.
///
/// A key with no slot is read as ignored, so the YAML loader reports it by its
/// dotted path as it does any other misspelt key.
struct Overlay<'a>(&'a mut Value);

impl<'de> DeserializeSeed<'de> for Overlay<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        if self.0.is_object() {
            deserializer.deserialize_any(self)
        } else {
            *self.0 = Value::deserialize(deserializer)?;
            Ok(())
        }
    }
}

impl<'de> Visitor<'de> for Overlay<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a dlq section")
    }

    // An empty block keeps the defaults.
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key::<String>()? {
            match self.0.get_mut(&key) {
                // scalo reads this one whole, and refuses a key it doesn't know.
                Some(slot) if key == "compress_rotated" => *slot = map.next_value()?,
                Some(slot) => map.next_value_seed(Overlay(slot))?,
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// Enrichment table configuration.
///
/// Supports two config formats:
/// - **Tagged:** `source` field with type-tagged enum (`file`, `mmdb`, `stix`, `sqlite`)
/// - **Flat:** `path` + `key_columns` only (treated as `File` with auto format detection)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, schemars::JsonSchema)]
#[serde(default)]
pub struct EnrichmentTableConfig {
    /// Table name used in VRL: `get_enrichment_table_record("name", ...)`.
    pub name: String,
    /// Path to enrichment data file (flat format).
    #[serde(default)]
    pub path: String,
    /// Lookup key column(s). Multiple columns are concatenated with `\x00`.
    #[serde(default)]
    pub key_columns: Vec<String>,
    /// Source definition (new tagged format). Takes precedence over `path`.
    #[serde(default)]
    pub source: Option<EnrichmentSourceConfig>,
    /// Per-column type coercion, matching Vector's file enrichment table
    /// `schema`. Without an entry a CSV cell stays a string, so
    /// `status_code: integer` is what makes `{"status_code": 1}` match, and a
    /// `timestamp` column is what makes a `{"from": ..., "to": ...}` date
    /// range able to match at all. Accepted values: `asis`, `bytes`,
    /// `string`, `int`, `integer`, `float`, `bool`, `boolean`, `date`,
    /// `date|<format>`, `timestamp`, `timestamp|<format>`. `asis` and
    /// `bytes` leave the cell alone. A `date` or `timestamp` cell with no zone
    /// reads as UTC on every node.
    #[serde(default)]
    pub schema: BTreeMap<String, String>,
    /// Optional periodic refresh.
    #[serde(default)]
    pub refresh: Option<RefreshConfig>,
    /// Maximum materialised table size in bytes. A load over it fails startup,
    /// and a refresh over it is refused and the table keeps the rows it has.
    #[serde(default)]
    pub max_bytes: Option<u64>,
}

impl EnrichmentTableConfig {
    /// Resolve the effective source config.
    ///
    /// If `source` is set (new format), use it directly.
    /// If only `path` is set (legacy format), treat as `File` with auto format detection.
    ///
    /// # Errors
    ///
    /// Returns an error when neither `source` nor `path` is set.
    pub fn resolved_source(&self) -> crate::Result<EnrichmentSourceConfig> {
        if let Some(ref source) = self.source {
            return Ok(source.clone());
        }
        if !self.path.is_empty() {
            return Ok(EnrichmentSourceConfig::File {
                path: self.path.clone(),
                format: None,
            });
        }
        Err(crate::Error::Enrichment(format!(
            "enrichment table '{}': no source configured (set 'source' or 'path')",
            self.name
        )))
    }
}

/// Source definition for an enrichment table. A key the source type does not
/// have fails the load.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum EnrichmentSourceConfig {
    File {
        path: String,
        #[serde(default)]
        format: Option<FileFormat>,
    },
    Mmdb {
        path: String,
    },
    /// A STIX 2.1 bundle on disk.
    Stix {
        path: String,
    },
    Sqlite {
        path: String,
        query: String,
    },
}

/// File format for enrichment table loading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    Csv,
    Json,
    Yaml,
    Auto,
}

/// Periodic refresh configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RefreshConfig {
    /// Refresh interval in seconds. Minimum enforced: 60.
    pub interval_secs: u64,
}

/// Pipeline identity and processing settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct PipelineConfig {
    /// Pipeline name, used in the producer's `client.id` and the log fields.
    pub name: String,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            name: "default".to_string(),
        }
    }
}

/// Which transport a stage uses.
///
/// One deployment runs one of them: `bus` is a broker between the stages,
/// `direct` is gRPC between them and needs no broker at all. The record and
/// the transform are identical either way -- only who hands the record over
/// changes. `kafka` and `grpc` are read as the same two, the names dfe-engine
/// renders, and a config always writes `bus` and `direct` back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Transport {
    /// Kafka topics.
    #[default]
    #[serde(alias = "kafka")]
    Bus,
    /// A scalo Push listener (source) or client (sink).
    #[serde(alias = "grpc")]
    Direct,
}

// Written by hand because the derive lists only the canonical names, and a
// validator must take the `grpc` and `kafka` an engine render carries.
impl schemars::JsonSchema for Transport {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Transport".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Which transport a stage uses.\n\nOne deployment runs one of them: `bus` is a broker between the stages, `direct` is gRPC between them and needs no broker at all. The record and the transform are identical either way -- only who hands the record over changes. `kafka` and `grpc` are read as the same two, the names dfe-engine renders, and a config always writes `bus` and `direct` back.",
            "oneOf": [
                {
                    "description": "Kafka topics.",
                    "type": "string",
                    "enum": ["bus", "kafka"]
                },
                {
                    "description": "A scalo Push listener (source) or client (sink).",
                    "type": "string",
                    "enum": ["direct", "grpc"]
                }
            ]
        })
    }
}

impl Transport {
    /// Whether this stage is on the direct transport.
    #[must_use]
    pub const fn is_direct(self) -> bool {
        matches!(self, Self::Direct)
    }
}

/// Source configuration: the bus topics to consume, or the Push listener to
/// accept records on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SourceConfig {
    /// `bus` consumes `topics`. `direct` accepts pushes on `listen`.
    pub transport: Transport,
    /// Address the Push listener binds on the direct transport.
    pub listen: String,
    /// TLS for `listen`: scalo's server `tls` section, with its profile,
    /// certificate, key, client CAs and `client_auth`. Unset, the listener
    /// serves plaintext, which production refuses off loopback unless
    /// `allow_insecure_transport` is set.
    pub listen_tls: Option<scalo::tls::ServerTlsConfig>,
    /// Let the source run plaintext in production, for in-cluster traffic a
    /// mesh already encrypts: `listen` off loopback, or a `plaintext` or
    /// `sasl_plaintext` Kafka consumer. Default `false`. SASL PLAIN still
    /// needs TLS.
    pub allow_insecure_transport: bool,
    pub brokers: Vec<String>,
    pub topics: Vec<String>,
    pub group_id: String,
    /// Bytes of fetched records librdkafka holds ahead of the pipeline, set
    /// as `queued.max.messages.kbytes`. One fetch can overshoot it by up to
    /// `max.partition.fetch.bytes`.
    pub max_buffer_bytes: u64,
    pub sasl: SaslConfig,
    pub tls: TlsConfig,
    pub auto_offset_reset: String,
    pub session_timeout_ms: u32,
    /// librdkafka statistics emission interval (ms). 0 = disabled.
    /// The statistics carry the broker RTT, consumer lag and queue depth
    /// metrics on `/metrics`, and the lag `/scaling/pressure` reports, so 0
    /// leaves that reading at zero.
    pub statistics_interval_ms: u32,
    /// Extra librdkafka options.
    pub librdkafka_options: BTreeMap<String, String>,
    /// On (the default), the source is acknowledged -- a Kafka offset commit, a
    /// Push answered OK -- only once the transformed records are delivered to
    /// the sink, so a crash or a failed send re-delivers rather than loses them.
    /// Off, it is acknowledged at receipt.
    pub acknowledgements: AcknowledgementsConfig,
}

impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            transport: Transport::default(),
            listen: "0.0.0.0:6000".to_string(),
            listen_tls: None,
            allow_insecure_transport: false,
            brokers: vec!["localhost:9092".to_string()],
            topics: vec!["events".to_string()],
            group_id: "dfe-transform-vrl".to_string(),
            max_buffer_bytes: 67_108_864, // 64 MiB
            sasl: SaslConfig::default(),
            tls: TlsConfig::default(),
            auto_offset_reset: "latest".to_string(),
            session_timeout_ms: 30_000,
            statistics_interval_ms: 5_000,
            librdkafka_options: BTreeMap::new(),
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

/// Sink configuration: the bus topic to produce to, or the Push listener to
/// send the transformed records on to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SinkConfig {
    /// `bus` produces to `topic`. `direct` pushes to `endpoint`.
    pub transport: Transport,
    /// Downstream Push listener on the direct transport, e.g. the loader.
    pub endpoint: String,
    /// Client TLS for an `https://` `endpoint`: scalo's client `tls` section.
    /// An `https://` endpoint with none takes scalo's defaults, and a section
    /// beside an `http://` endpoint is refused at startup.
    pub endpoint_tls: Option<scalo::tls::ClientTlsConfig>,
    pub brokers: Vec<String>,
    pub topic: String,
    /// Compression: none, gzip, lz4, snappy, zstd.
    pub compression: String,
    /// Maximum producer buffer size in bytes.
    pub max_buffer_bytes: u64,
    pub sasl: SaslConfig,
    pub tls: TlsConfig,
    /// Let a `plaintext` or `sasl_plaintext` Kafka producer start in
    /// production, for in-cluster traffic a mesh already encrypts. Default
    /// `false`. SASL PLAIN still needs TLS.
    pub allow_insecure_transport: bool,
    /// Producer delivery timeout (ms). Capped at 15 s while a direct source
    /// holds its acknowledgements, so a report arrives inside the hold;
    /// `message.timeout.ms` or `delivery.timeout.ms` in `librdkafka_options`
    /// overrides the cap.
    pub message_timeout_ms: u32,
    /// Extra librdkafka options.
    pub librdkafka_options: BTreeMap<String, String>,
}

impl Default for SinkConfig {
    fn default() -> Self {
        Self {
            transport: Transport::default(),
            endpoint: "http://dfe-loader:6000".to_string(),
            endpoint_tls: None,
            brokers: vec!["localhost:9092".to_string()],
            topic: String::new(),
            compression: "zstd".to_string(),
            max_buffer_bytes: 67_108_864, // 64 MiB
            sasl: SaslConfig::default(),
            tls: TlsConfig::default(),
            allow_insecure_transport: false,
            message_timeout_ms: 300_000,
            librdkafka_options: BTreeMap::new(),
        }
    }
}

/// VRL transform file configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct TransformConfig {
    /// Directory to load all .vrl transform files from (sorted by filename).
    pub dir: Option<String>,
    /// Explicit list of .vrl file paths (loaded in order).
    pub files: Option<Vec<String>>,
}

/// The most `vrl.limit_scale` multiplies a limit by.
pub const MAX_LIMIT_SCALE: u8 = 16;

/// Limits on the VRL programs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct VrlConfig {
    /// Multiplies the limits on the bytes and values one record may take, for a
    /// pod given more memory. A limit that is there for time stays as it is.
    #[schemars(range(min = 1, max = MAX_LIMIT_SCALE))]
    pub limit_scale: u8,
}

impl Default for VrlConfig {
    fn default() -> Self {
        Self { limit_scale: 1 }
    }
}

impl VrlConfig {
    #[must_use]
    pub const fn scale(&self) -> Scale {
        Scale::new(self.limit_scale)
    }
}

// =============================================================================
// Config loading cascade -- uses scalo flat_env helpers
// =============================================================================

use scalo::config::flat_env::{
    ApplyFlatEnv, Normalize, flat_env_list, flat_env_string, flat_env_string_sensitive,
};

/// The prefix of every env var this app reads, before the `_` that joins a setting.
pub const ENV_PREFIX: &str = "DFE_TRANSFORM_VRL";

/// Flat env overrides for K8s-friendly single-underscore env vars.
///
/// `deployment::contract()` declares the per-endpoint SASL names the chart
/// mounts, so a rename here without one there stops the credential arriving.
/// Uses scalo `flat_env_*` helpers for consistent parsing and logging.
impl ApplyFlatEnv for Config {
    fn apply_flat_env(&mut self, prefix: &str) {
        // Pipeline
        if let Some(v) = flat_env_string(prefix, "PIPELINE_NAME") {
            self.pipeline.name = v;
        }
        // Shared Kafka credentials, applied before the per-endpoint names so
        // those override them. One cluster with one SCRAM principal is the
        // default shape, so one pair feeds both endpoints.
        if let Some(v) = flat_env_string(prefix, "KAFKA_SASL_USERNAME") {
            self.source.sasl.username.clone_from(&v);
            self.sink.sasl.username = v;
        }
        if let Some(v) = flat_env_string_sensitive(prefix, "KAFKA_SASL_PASSWORD") {
            self.source.sasl.password = SensitiveString::new(v.clone());
            self.sink.sasl.password = SensitiveString::new(v);
        }
        // The chart mounts it from the credential's Secret in librdkafka's
        // spelling, and `validate` refuses a mechanism it does not know.
        if let Some(v) = flat_env_string(prefix, "KAFKA_SASL_MECHANISM") {
            self.source.sasl.mechanism.clone_from(&v);
            self.sink.sasl.mechanism = v;
        }
        // A TLS listener turns TLS on for both endpoints. Any other protocol
        // leaves the setting alone: writing false would switch off TLS the
        // config file turned on.
        if flat_env_string(prefix, "KAFKA_SECURITY_PROTOCOL")
            .is_some_and(|protocol| protocol.to_ascii_uppercase().contains("SSL"))
        {
            self.source.tls.enabled = true;
            self.sink.tls.enabled = true;
        }
        // Source
        if let Some(v) = flat_env_string(prefix, "SOURCE_TRANSPORT") {
            self.source.transport = parse_transport(&v, self.source.transport);
        }
        if let Some(v) = flat_env_string(prefix, "SOURCE_LISTEN") {
            self.source.listen = v;
        }
        if let Some(v) = flat_env_list(prefix, "SOURCE_BROKERS") {
            self.source.brokers = v;
        }
        if let Some(v) = flat_env_list(prefix, "SOURCE_TOPICS") {
            self.source.topics = v;
        }
        if let Some(v) = flat_env_string(prefix, "SOURCE_GROUP_ID") {
            self.source.group_id = v;
        }
        if let Some(v) = flat_env_string(prefix, "SOURCE_SASL_USERNAME") {
            self.source.sasl.username = v;
        }
        if let Some(v) = flat_env_string_sensitive(prefix, "SOURCE_SASL_PASSWORD") {
            self.source.sasl.password = SensitiveString::new(v);
        }
        // Sink
        if let Some(v) = flat_env_string(prefix, "SINK_TRANSPORT") {
            self.sink.transport = parse_transport(&v, self.sink.transport);
        }
        if let Some(v) = flat_env_string(prefix, "SINK_ENDPOINT") {
            self.sink.endpoint = v;
        }
        if let Some(v) = flat_env_list(prefix, "SINK_BROKERS") {
            self.sink.brokers = v;
        }
        if let Some(v) = flat_env_string(prefix, "SINK_TOPIC") {
            self.sink.topic = v;
        }
        if let Some(v) = flat_env_string(prefix, "SINK_COMPRESSION") {
            self.sink.compression = v;
        }
        if let Some(v) = flat_env_string(prefix, "SINK_SASL_USERNAME") {
            self.sink.sasl.username = v;
        }
        if let Some(v) = flat_env_string_sensitive(prefix, "SINK_SASL_PASSWORD") {
            self.sink.sasl.password = SensitiveString::new(v);
        }
        // Transforms
        if let Some(v) = flat_env_string(prefix, "TRANSFORMS_DIR") {
            self.transforms.dir = Some(v);
        }
        // DLQ: scalo's own names, then the short topic name every DFE app takes.
        self.dlq.apply_flat_env(&format!("{prefix}_DLQ"));
        if let Some(v) = flat_env_string(prefix, "DLQ_TOPIC") {
            self.dlq.kafka.routing = DlqRouting::Common;
            self.dlq.kafka.common_topic = Some(v);
        }
    }
}

/// Parse a transport name from the environment, keeping `current` on anything
/// unrecognised so a typo cannot silently move a deployment off its transport.
fn parse_transport(value: &str, current: Transport) -> Transport {
    match value.trim().to_ascii_lowercase().as_str() {
        "bus" | "kafka" => Transport::Bus,
        "direct" | "grpc" => Transport::Direct,
        other => {
            tracing::warn!(
                value = other,
                "unknown transport, keeping the configured one"
            );
            current
        }
    }
}

/// Normalise config after all sources merge.
/// Infers implied settings regardless of how values arrived.
impl Normalize for Config {
    fn normalize(&mut self) {
        // Either half of the credential enables SASL -- keying on the username
        // alone leaves a password-only config on scalo's plaintext default.
        if !self.source.sasl.username.is_empty() || !self.source.sasl.password.is_empty() {
            self.source.sasl.enabled = true;
        }
        if !self.sink.sasl.username.is_empty() || !self.sink.sasl.password.is_empty() {
            self.sink.sasl.enabled = true;
        }
        // TLS cert present -> enable TLS
        if !self.source.tls.client.ca_paths.is_empty() {
            self.source.tls.enabled = true;
        }
        if !self.sink.tls.client.ca_paths.is_empty() {
            self.sink.tls.enabled = true;
        }
    }
}

impl Config {
    /// Register the `pipeline`, `source`, `sink`, `transforms` and `vrl` sections
    /// for scalo's redacted config dump.
    pub fn register_sections(&self) {
        use scalo::config::registry;
        registry::register("pipeline", &self.pipeline);
        registry::register("source", &self.source);
        registry::register("sink", &self.sink);
        registry::register("transforms", &self.transforms);
        registry::register("vrl", &self.vrl);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    /// The loader the binary runs: the named file, or the cascade, then env.
    /// The error is its text, since scalo's `ConfigError` is too large for a `Result`.
    fn load(path: Option<&str>) -> std::result::Result<Config, String> {
        scalo::config::load_typed::<Config>(path, ENV_PREFIX).map_err(|e| e.to_string())
    }

    #[test]
    fn default_config_has_sensible_defaults() {
        let config = Config::default();
        assert_eq!(config.pipeline.name, "default");
        assert_eq!(config.sink.compression, "zstd");
        assert_eq!(config.source.transport, Transport::Bus);
        assert_eq!(config.sink.transport, Transport::Bus);
    }

    #[test]
    fn source_acknowledgements_are_on_unless_the_file_turns_them_off() {
        assert!(Config::default().source.acknowledgements.enabled);

        let untouched: Config = scalo::yaml::from_str(
            "source:\n  topics: [events]\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert!(
            untouched.source.acknowledgements.enabled,
            "a source section without the key keeps the default"
        );

        let off: Config = scalo::yaml::from_str(
            "source:\n  acknowledgements:\n    enabled: false\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert!(!off.source.acknowledgements.enabled);
    }

    /// A `dlq:` block that leaves the topic out still writes to the fleet's
    /// transform topic, and one that names its own is left alone.
    #[test]
    fn dead_letters_keep_the_transform_topic_unless_the_config_names_another() {
        for (yaml, topic, routing) in [
            ("", "dfe_transform_dlq", DlqRouting::Common),
            ("dlq:\n", "dfe_transform_dlq", DlqRouting::Common),
            (
                "dlq:\n  file:\n    path: /tmp/dead\n",
                "dfe_transform_dlq",
                DlqRouting::Common,
            ),
            (
                "dlq:\n  kafka:\n    common_topic: mine\n",
                "mine",
                DlqRouting::Common,
            ),
            (
                "dlq:\n  kafka:\n    routing: per_table\n",
                "dfe_transform_dlq",
                DlqRouting::PerTable,
            ),
        ] {
            let config: Config =
                scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
            assert_eq!(
                config.dlq.kafka.common_topic.as_deref(),
                Some(topic),
                "{yaml}"
            );
            assert_eq!(config.dlq.kafka.routing, routing, "{yaml}");
        }
    }

    #[test]
    fn the_dead_letter_payload_limit_is_unset_unless_a_block_sets_it() {
        for (yaml, want) in [
            ("dlq:\n  enabled: true\n", None),
            ("dlq:\n  max_payload_bytes: null\n", Some(usize::MAX)),
            ("dlq:\n  max_payload_bytes: 100\n", Some(100)),
        ] {
            let config: Config =
                scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
            assert_eq!(config.dlq.max_payload_bytes, want, "{yaml}");
        }
        assert_eq!(Config::default().dlq.max_payload_bytes, None);
        let word = "dlq:\n  max_payload_bytes: unset\n";
        let read: Result<Config, _> =
            scalo::yaml::from_str(word, "config.yaml", scalo::yaml::Profile::Config);
        assert!(read.is_err(), "a word is no limit");
    }

    /// `compress_rotated` is read whole, so a level nobody set by default
    /// still lands.
    #[test]
    fn a_compression_level_under_dlq_is_kept() {
        let config: Config = scalo::yaml::from_str(
            "dlq:\n  file:\n    compress_rotated:\n      codec: zstd\n      level: 6\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert_eq!(config.dlq.file.compress_rotated.level, Some(6));
    }

    /// A field the defaults leave out of their serialised form would be
    /// reported as misspelt and dropped.
    #[test]
    fn every_dlq_field_has_a_slot_in_the_defaults() {
        let schema = serde_json::to_value(schemars::schema_for!(DlqConfig)).unwrap();
        let defaults = dlq_slots().unwrap();
        for (section, held) in [
            (&schema, &defaults),
            (&schema["$defs"]["FileDlqConfig"], &defaults["file"]),
            (&schema["$defs"]["KafkaDlqConfig"], &defaults["kafka"]),
        ] {
            for field in section["properties"].as_object().unwrap().keys() {
                assert!(held.get(field).is_some(), "no slot for {field}");
            }
        }
    }

    #[test]
    fn the_dlq_env_names_reach_the_config() {
        let config = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_DLQ_ENABLED", Some("false")),
                ("DFE_TRANSFORM_VRL_DLQ_TOPIC", Some("mine")),
                ("DFE_TRANSFORM_VRL_DLQ_KAFKA_COMMON_TOPIC", Some("longer")),
                ("DFE_TRANSFORM_VRL_DLQ_KAFKA_ROUTING", Some("per_table")),
                ("DFE_TRANSFORM_VRL_DLQ_MODE", Some("kafka_only")),
                ("DFE_TRANSFORM_VRL_DLQ_FILE_PATH", Some("/tmp/dead")),
            ],
            || load(None).unwrap(),
        );
        assert!(!config.dlq.enabled);
        assert_eq!(config.dlq.kafka.common_topic.as_deref(), Some("mine"));
        // `DLQ_TOPIC` names one common topic, so it outranks the routing name.
        assert_eq!(config.dlq.kafka.routing, DlqRouting::Common);
        assert_eq!(config.dlq.mode, scalo::dlq::DlqMode::KafkaOnly);
        assert_eq!(config.dlq.file.path, std::path::Path::new("/tmp/dead"));

        // Without `DLQ_TOPIC` the two long names are read as they are.
        let config = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_DLQ_KAFKA_COMMON_TOPIC", Some("longer")),
                ("DFE_TRANSFORM_VRL_DLQ_KAFKA_ROUTING", Some("per_table")),
            ],
            || load(None).unwrap(),
        );
        assert_eq!(config.dlq.kafka.common_topic.as_deref(), Some("longer"));
        assert_eq!(config.dlq.kafka.routing, DlqRouting::PerTable);
    }

    #[test]
    fn the_configuration_page_lists_every_dlq_env_name() {
        let page = include_str!("../../docs/reference/configuration.md");
        for var in DlqConfig::env_var_docs(&format!("{ENV_PREFIX}_DLQ")) {
            let row = format!("| `{}` | `dlq.{}`", var.name, var.field_path);
            assert!(page.contains(&row), "no row {row}");
        }
    }

    #[test]
    fn load_from_yaml_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.yaml");

        std::fs::write(
            &path,
            r#"
pipeline:
  name: "test-pipeline"
source:
  brokers: ["kafka-1:9092", "kafka-2:9092"]
  topics: ["events"]
  group_id: "test-group"
sink:
  brokers: ["kafka-1:9092"]
  topic: "output"
"#,
        )
        .unwrap();

        let config = load(Some(path.to_str().unwrap())).unwrap();
        assert_eq!(config.pipeline.name, "test-pipeline");
        assert_eq!(config.source.brokers, vec!["kafka-1:9092", "kafka-2:9092"]);
        assert_eq!(config.source.topics, vec!["events"]);
        assert_eq!(config.sink.topic, "output");
    }

    #[test]
    fn load_missing_explicit_path_names_the_path() {
        // An explicit `--config <path>` fails fast: falling back to defaults
        // hid mount-path typos and surfaced as a misleading "sink.topic must
        // not be empty" several stages later.
        let err = load(Some("/nonexistent/path.yaml")).unwrap_err();
        assert!(
            err.contains("/nonexistent/path.yaml"),
            "error must include the actual missing path, got: {err}"
        );
    }

    #[test]
    fn load_no_path_with_no_file_in_the_cascade_returns_defaults() {
        // No `--config` and nothing in the working directory for scalo's
        // cascade to find: the defaults, and a `config.yaml` there is no file
        // the cascade reads.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("config.yaml"),
            "pipeline:\n  name: from-the-working-directory\n",
        )
        .unwrap();
        let prev_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(tmp.path()).unwrap();
        // `load` reads the process environment, so it runs under temp_env's
        // lock -- otherwise a flat-env test's override window supplies the
        // name this asserts is a default.
        let config = temp_env::with_var("DFE_TRANSFORM_VRL_PIPELINE_NAME", None::<&str>, || {
            load(None)
        });
        std::env::set_current_dir(prev_cwd).unwrap();
        assert_eq!(config.unwrap().pipeline.name, "default");
    }

    /// Both sides' plaintext opt-ins are off by default and reach the config
    /// from the double-underscore env form.
    #[test]
    fn the_plaintext_opt_ins_reach_the_config_from_the_env() {
        let unset = Config::default();
        assert!(!unset.source.allow_insecure_transport);
        assert!(!unset.sink.allow_insecure_transport);
        let config = temp_env::with_vars(
            [
                (
                    "DFE_TRANSFORM_VRL_SOURCE__ALLOW_INSECURE_TRANSPORT",
                    Some("true"),
                ),
                (
                    "DFE_TRANSFORM_VRL_SINK__ALLOW_INSECURE_TRANSPORT",
                    Some("true"),
                ),
            ],
            || load(None),
        )
        .unwrap();
        assert!(config.source.allow_insecure_transport);
        assert!(config.sink.allow_insecure_transport);
    }

    #[test]
    fn normalize_enables_sasl_when_username_set() {
        let mut config = Config::default();
        assert!(!config.source.sasl.enabled);

        config.source.sasl.username = "alice".to_string();
        config.normalize();

        assert!(config.source.sasl.enabled);
    }

    #[test]
    fn normalize_enables_tls_when_ca_cert_set() {
        let mut config = Config::default();
        assert!(!config.source.tls.enabled);

        config.source.tls.client.ca_paths = vec!["/etc/ssl/ca.crt".into()];
        config.normalize();

        assert!(config.source.tls.enabled);
    }

    #[test]
    fn normalize_does_not_enable_sasl_without_username() {
        let mut config = Config::default();
        config.normalize();
        assert!(!config.source.sasl.enabled);
        assert!(!config.sink.sasl.enabled);
    }

    #[test]
    fn serde_roundtrip() {
        let config = Config::default();
        let yaml = scalo::yaml::to_string(&config).unwrap();
        let deserialized: Config =
            scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(config.pipeline.name, deserialized.pipeline.name);
        assert_eq!(config.source.group_id, deserialized.source.group_id);
        assert_eq!(config.dlq, deserialized.dlq);
    }

    #[test]
    fn a_source_from_an_older_render_still_loads() {
        // An engine render from before JSON-only still carries source.format.
        let yaml = "source:\n  format: auto\n  group_id: cg\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
                .unwrap_or_else(|e| panic!("the removed key is ignored, not refused: {e}"));
        assert_eq!(config.source.group_id, "cg");
    }

    #[test]
    fn sasl_config_defaults() {
        let sasl = SaslConfig::default();
        assert!(!sasl.enabled);
        assert_eq!(sasl.mechanism, "scram_sha_512");
        assert_eq!(sasl.username, "");
        assert!(sasl.password.is_empty());
    }

    /// Every TLS key the `tls` section replaced fails the load on the source and
    /// the sink, naming the key to set, so an old config never runs with its CA
    /// or client certificate dropped.
    #[test]
    fn a_removed_tls_key_fails_the_load_naming_its_replacement() {
        for endpoint in ["source", "sink"] {
            for (key, replacement) in [
                ("ca_cert_file: /ca.pem", "ca_paths with trust: bundle"),
                ("cert_file: /c.pem", "client_cert_path"),
                ("key_file: /k.pem", "client_key_path"),
                ("ca_cert_file: null", "ca_paths with trust: bundle"),
                ("ca_path: /ca.pem", "ca_paths"),
            ] {
                let yaml = format!("{endpoint}:\n  tls:\n    {key}\n");
                let error = scalo::yaml::from_str::<Config>(
                    &yaml,
                    "config.yaml",
                    scalo::yaml::Profile::Config,
                )
                .err()
                .unwrap_or_else(|| panic!("loaded without error: {yaml}"))
                .to_string();
                assert!(error.contains(replacement), "{yaml}: {error}");
            }
        }
    }

    #[test]
    fn tls_config_defaults() {
        let tls = TlsConfig::default();
        assert!(!tls.enabled);
        assert_eq!(tls.client.ca_paths, Vec::<std::path::PathBuf>::new());
    }

    #[test]
    fn enrichment_table_config_empty_by_default() {
        let config = Config::default();
        assert_eq!(config.enrichment_tables, [] as [EnrichmentTableConfig; 0]);
    }

    #[test]
    fn enrichment_config_legacy_flat_format() {
        let yaml = r#"
enrichment_tables:
  - name: "services"
    path: "/data/services.csv"
    key_columns: ["service_id"]
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(config.enrichment_tables.len(), 1);
        let table = &config.enrichment_tables[0];
        assert_eq!(table.name, "services");
        assert_eq!(table.path, "/data/services.csv");
        let source = table.resolved_source().unwrap();
        assert!(matches!(source, EnrichmentSourceConfig::File { .. }));
    }

    #[test]
    fn enrichment_config_schema_column_types() {
        let yaml = r#"
enrichment_tables:
  - name: "services"
    path: "/data/services.csv"
    key_columns: ["service_id"]
    schema:
      status_code: "integer"
      commissioned: "date|%d/%m/%Y"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let table = &config.enrichment_tables[0];
        assert_eq!(
            table.schema.get("status_code").map(String::as_str),
            Some("integer")
        );
        assert_eq!(
            table.schema.get("commissioned").map(String::as_str),
            Some("date|%d/%m/%Y")
        );
    }

    #[test]
    fn enrichment_config_schema_absent_is_empty() {
        let yaml = r#"
enrichment_tables:
  - name: "services"
    path: "/data/services.csv"
    key_columns: ["service_id"]
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert!(config.enrichment_tables[0].schema.is_empty());
    }

    #[test]
    fn enrichment_config_new_tagged_mmdb() {
        let yaml = r#"
enrichment_tables:
  - name: "geoip"
    source:
      type: mmdb
      path: "/data/GeoLite2-City.mmdb"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let source = config.enrichment_tables[0].resolved_source().unwrap();
        assert!(matches!(source, EnrichmentSourceConfig::Mmdb { .. }));
    }

    /// Nothing fetches a TAXII feed, so a STIX source names a file, and a key
    /// a source does not have fails the load rather than being dropped.
    #[test]
    fn an_enrichment_source_refuses_keys_it_does_not_have() {
        for (source, key) in [
            (
                "type: stix\n      url: \"https://taxii.example.com/objects\"",
                "url",
            ),
            (
                "type: stix\n      path: \"/a.json\"\n      collection: \"c1\"",
                "collection",
            ),
            (
                "type: file\n      path: \"/a.csv\"\n      formt: csv",
                "formt",
            ),
        ] {
            let yaml = format!(
                "enrichment_tables:\n  - name: \"t\"\n    source:\n      {source}\n    key_columns: [\"k\"]\n"
            );
            let err =
                scalo::yaml::from_str::<Config>(&yaml, "config.yaml", scalo::yaml::Profile::Config)
                    .unwrap_err()
                    .to_string();
            assert!(err.contains(key), "{key}: {err}");
        }
    }

    #[test]
    fn enrichment_config_stix_with_file() {
        let yaml = r#"
enrichment_tables:
  - name: "threats"
    source:
      type: stix
      path: "/data/stix-bundle.json"
    key_columns: ["indicator"]
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let source = config.enrichment_tables[0].resolved_source().unwrap();
        let EnrichmentSourceConfig::Stix { path } = source else {
            unreachable!("expected Stix");
        };
        assert_eq!(path, "/data/stix-bundle.json");
    }

    #[test]
    fn enrichment_config_sqlite() {
        let yaml = r#"
enrichment_tables:
  - name: "subscribers"
    source:
      type: sqlite
      path: "/data/subs.db"
      query: "SELECT msisdn, plan FROM subscribers"
    key_columns: ["msisdn"]
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let source = config.enrichment_tables[0].resolved_source().unwrap();
        assert!(matches!(source, EnrichmentSourceConfig::Sqlite { .. }));
    }

    #[test]
    fn enrichment_config_resolved_source_error_when_empty() {
        let config = EnrichmentTableConfig::default();
        assert!(config.resolved_source().is_err());
    }

    #[test]
    fn enrichment_config_with_refresh() {
        let yaml = r#"
enrichment_tables:
  - name: "threats"
    source:
      type: stix
      path: "/data/stix-bundle.json"
    key_columns: ["indicator"]
    refresh:
      interval_secs: 3600
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let refresh = config.enrichment_tables[0].refresh.as_ref().unwrap();
        assert_eq!(refresh.interval_secs, 3600);
    }

    // ---------------------------------------------------------------------
    // Flat env overrides
    //
    // These drive `apply_flat_env` on a `Config::default()` directly, never
    // `load` -- a load touches the CWD and the global config cascade, so it is
    // order-dependent under a parallel harness.
    // ---------------------------------------------------------------------

    /// Every name `apply_flat_env` reads must land on its field. A name that is
    /// written but never read is the defect class this closes, so the shared
    /// SASL pair gets its own pass -- the per-endpoint names shadow it.
    #[test]
    fn flat_env_applies_every_supported_name() {
        let vars: Vec<(&str, Option<&str>)> = vec![
            ("DFE_TRANSFORM_VRL_PIPELINE_NAME", Some("edge")),
            ("DFE_TRANSFORM_VRL_SOURCE_BROKERS", Some("b1:9092,b2:9092")),
            ("DFE_TRANSFORM_VRL_SOURCE_TOPICS", Some("t1,t2")),
            ("DFE_TRANSFORM_VRL_SOURCE_GROUP_ID", Some("cg")),
            ("DFE_TRANSFORM_VRL_SOURCE_SASL_USERNAME", Some("src-user")),
            ("DFE_TRANSFORM_VRL_SOURCE_SASL_PASSWORD", Some("src-pass")),
            ("DFE_TRANSFORM_VRL_SINK_BROKERS", Some("b3:9092")),
            ("DFE_TRANSFORM_VRL_SINK_TOPIC", Some("out")),
            ("DFE_TRANSFORM_VRL_SINK_COMPRESSION", Some("lz4")),
            ("DFE_TRANSFORM_VRL_SINK_SASL_USERNAME", Some("sink-user")),
            ("DFE_TRANSFORM_VRL_SINK_SASL_PASSWORD", Some("sink-pass")),
            ("DFE_TRANSFORM_VRL_TRANSFORMS_DIR", Some("/etc/vrl")),
        ];

        let config = temp_env::with_vars(vars, || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            config
        });

        assert_eq!(config.pipeline.name, "edge");
        assert_eq!(config.source.brokers, vec!["b1:9092", "b2:9092"]);
        assert_eq!(config.source.topics, vec!["t1", "t2"]);
        assert_eq!(config.source.group_id, "cg");
        assert_eq!(config.source.sasl.username, "src-user");
        assert_eq!(config.source.sasl.password.expose(), "src-pass");
        assert_eq!(config.sink.brokers, vec!["b3:9092"]);
        assert_eq!(config.sink.topic, "out");
        assert_eq!(config.sink.compression, "lz4");
        assert_eq!(config.sink.sasl.username, "sink-user");
        assert_eq!(config.sink.sasl.password.expose(), "sink-pass");
        assert_eq!(config.transforms.dir.as_deref(), Some("/etc/vrl"));

        let shared = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME", Some("shared-user")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD", Some("shared-pass")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_MECHANISM", Some("PLAIN")),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                config
            },
        );

        assert_eq!(shared.source.sasl.username, "shared-user");
        assert_eq!(shared.source.sasl.password.expose(), "shared-pass");
        assert_eq!(shared.source.sasl.mechanism, "PLAIN");
    }

    /// `config` after the flat env layer and normalise, with
    /// `DFE_TRANSFORM_VRL_KAFKA_SASL_MECHANISM` set to `mechanism` (unset for `None`)
    /// beside a complete shared credential, as the chart renders a bus pod.
    fn with_secret_mechanism(mechanism: Option<&str>) -> Config {
        temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME", Some("api-key")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD", Some("api-secret")),
                (
                    "DFE_TRANSFORM_VRL_KAFKA_SECURITY_PROTOCOL",
                    Some("SASL_SSL"),
                ),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_MECHANISM", mechanism),
            ],
            || {
                let mut config = Config::default();
                config.sink.topic = "out".to_string();
                config.transforms.dir = Some("/etc/dfe-transform-vrl-transforms".to_string());
                config.apply_flat_env(ENV_PREFIX);
                config.normalize();
                config
            },
        )
    }

    /// The Kafka Secret carries the broker's mechanism in librdkafka's
    /// spelling, and both clients must dial with it. Confluent Cloud serves
    /// PLAIN alone, so a client left on the SCRAM default never joins.
    #[test]
    fn the_secret_mechanism_reaches_both_clients_in_every_spelling() {
        for (given, sent) in [
            ("PLAIN", "PLAIN"),
            ("SCRAM-SHA-256", "SCRAM-SHA-256"),
            ("SCRAM-SHA-512", "SCRAM-SHA-512"),
            ("plain", "PLAIN"),
            ("scram_sha_256", "SCRAM-SHA-256"),
        ] {
            let config = with_secret_mechanism(Some(given));

            assert_eq!(config.source.sasl.mechanism, given);
            assert_eq!(config.sink.sasl.mechanism, given);
            config
                .validate()
                .unwrap_or_else(|e| panic!("{given}: refused at startup: {e}"));
            let consumer = crate::kafka::build_consumer_config(&config.source);
            let producer = crate::kafka::build_producer_config(&config.sink, "p");
            assert_eq!(consumer.sasl_mechanism.as_deref(), Some(sent), "{given}");
            assert_eq!(producer.sasl_mechanism.as_deref(), Some(sent), "{given}");
        }
    }

    /// No mechanism in the env, or the empty one a plaintext broker's Secret
    /// carries, leaves the clients on the built-in SCRAM-SHA-512.
    #[test]
    fn an_absent_or_empty_secret_mechanism_keeps_the_default() {
        for mechanism in [None, Some("")] {
            let config = with_secret_mechanism(mechanism);

            assert_eq!(
                config.source.sasl.mechanism, "scram_sha_512",
                "{mechanism:?}"
            );
            assert_eq!(config.sink.sasl.mechanism, "scram_sha_512", "{mechanism:?}");
            assert!(config.validate().is_ok(), "{mechanism:?}");
            assert_eq!(
                crate::kafka::build_consumer_config(&config.source)
                    .sasl_mechanism
                    .as_deref(),
                Some("SCRAM-SHA-512")
            );
        }
    }

    /// A mechanism the transform cannot authenticate with stops startup rather
    /// than reaching the broker.
    #[test]
    fn an_unknown_secret_mechanism_is_refused_at_startup() {
        for mechanism in ["GSSAPI", "OAUTHBEARER", "SCRAM-SHA-1"] {
            let err = with_secret_mechanism(Some(mechanism))
                .validate()
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("source.sasl.mechanism") && err.contains(mechanism),
                "{mechanism}: expected the key and the value in the error, got: {err}"
            );
        }
    }

    /// One cluster with one SCRAM principal is the default shape, so the shared
    /// pair must reach both endpoints.
    #[test]
    fn flat_env_kafka_sasl_fans_out_to_source_and_sink() {
        let config = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME", Some("scram-user")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD", Some("scram-pass")),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                config
            },
        );

        assert_eq!(config.source.sasl.username, "scram-user");
        assert_eq!(config.source.sasl.password.expose(), "scram-pass");
        assert_eq!(config.sink.sasl.username, "scram-user");
        assert_eq!(config.sink.sasl.password.expose(), "scram-pass");
    }

    /// Two clusters: the endpoint-specific name overrides the shared one, and
    /// the endpoint left unset still gets the shared credential. Both
    /// directions, because the shared block only sits above BOTH per-endpoint
    /// blocks -- checking one direction lets it slide between them unnoticed.
    #[test]
    fn flat_env_endpoint_sasl_overrides_shared() {
        let sink_specific = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME", Some("shared-user")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD", Some("shared-pass")),
                ("DFE_TRANSFORM_VRL_SINK_SASL_USERNAME", Some("sink-user")),
                ("DFE_TRANSFORM_VRL_SINK_SASL_PASSWORD", Some("sink-pass")),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                config
            },
        );

        assert_eq!(sink_specific.source.sasl.username, "shared-user");
        assert_eq!(sink_specific.source.sasl.password.expose(), "shared-pass");
        assert_eq!(sink_specific.sink.sasl.username, "sink-user");
        assert_eq!(sink_specific.sink.sasl.password.expose(), "sink-pass");

        let source_specific = temp_env::with_vars(
            [
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME", Some("shared-user")),
                ("DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD", Some("shared-pass")),
                ("DFE_TRANSFORM_VRL_SOURCE_SASL_USERNAME", Some("src-user")),
                ("DFE_TRANSFORM_VRL_SOURCE_SASL_PASSWORD", Some("src-pass")),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                config
            },
        );

        assert_eq!(source_specific.source.sasl.username, "src-user");
        assert_eq!(source_specific.source.sasl.password.expose(), "src-pass");
        assert_eq!(source_specific.sink.sasl.username, "shared-user");
        assert_eq!(source_specific.sink.sasl.password.expose(), "shared-pass");
    }

    /// `config` with `DFE_TRANSFORM_VRL_KAFKA_SECURITY_PROTOCOL` set to `protocol`,
    /// or unset for `None`, through the flat env layer.
    fn with_security_protocol(config: Config, protocol: Option<&str>) -> Config {
        temp_env::with_var(
            "DFE_TRANSFORM_VRL_KAFKA_SECURITY_PROTOCOL",
            protocol,
            || {
                let mut config = config;
                config.apply_flat_env(ENV_PREFIX);
                config
            },
        )
    }

    /// The chart stamps the broker's protocol, and a TLS listener needs TLS on
    /// both endpoints whatever case the protocol is spelled in.
    #[test]
    fn an_ssl_security_protocol_turns_tls_on_for_both_endpoints() {
        for protocol in ["SASL_SSL", "SSL", "sasl_ssl"] {
            let config = with_security_protocol(Config::default(), Some(protocol));
            assert!(
                config.source.tls.enabled,
                "{protocol}: source TLS stayed off"
            );
            assert!(config.sink.tls.enabled, "{protocol}: sink TLS stayed off");
        }
    }

    #[test]
    fn a_plaintext_or_unset_security_protocol_leaves_tls_off() {
        for protocol in [Some("SASL_PLAINTEXT"), Some("PLAINTEXT"), None] {
            let config = with_security_protocol(Config::default(), protocol);
            assert!(
                !config.source.tls.enabled,
                "{protocol:?}: source TLS came on"
            );
            assert!(!config.sink.tls.enabled, "{protocol:?}: sink TLS came on");
        }
    }

    /// The env only ever turns TLS on, so a plaintext protocol cannot switch
    /// off the TLS a config file asked for.
    #[test]
    fn a_plaintext_security_protocol_keeps_tls_the_config_file_turned_on() {
        let file: Config = scalo::yaml::from_str(
            "source:\n  tls:\n    enabled: true\nsink:\n  tls:\n    enabled: true\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();

        let config = with_security_protocol(file, Some("SASL_PLAINTEXT"));

        assert!(config.source.tls.enabled, "source TLS was switched off");
        assert!(config.sink.tls.enabled, "sink TLS was switched off");
    }

    /// The config registry serialises the whole section into a process-global
    /// and redacts on the way out by field name. The type must redact instead.
    #[test]
    fn a_serialised_sasl_section_never_carries_the_password() {
        let sasl = SaslConfig {
            enabled: true,
            username: "scram-user".to_string(),
            password: SensitiveString::new("hunter2"),
            ..SaslConfig::default()
        };

        let rendered = serde_json::to_string(&sasl).unwrap();

        assert!(
            !rendered.contains("hunter2"),
            "the password reached a serialised output: {rendered}"
        );
        assert!(
            format!("{sasl:?}").contains("***REDACTED***"),
            "Debug must redact the password, got: {sasl:?}"
        );
    }

    /// A load that merges env serialises the file-sourced config, so a password
    /// read without the secret exposed arrives at the broker as the redaction constant.
    #[test]
    fn a_password_from_the_config_file_survives_the_env_merge() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("with-password.yaml");

        std::fs::write(
            &path,
            r"
source:
  sasl:
    enabled: true
    username: scram-user
    password: from-the-file
",
        )
        .unwrap();

        // Any prefixed variable makes the load round-trip the file's config.
        let config = temp_env::with_var("DFE_TRANSFORM_VRL_PIPELINE_NAME", Some("edge"), || {
            load(Some(path.to_str().unwrap()))
        })
        .unwrap();

        assert_eq!(config.pipeline.name, "edge");
        assert_eq!(config.source.sasl.password.expose(), "from-the-file");
    }

    /// dfe-engine renders a stage's transport by its mechanism, so a config
    /// file naming `grpc` or `kafka` must load through `--config` as the stage
    /// it names, not stop the process.
    #[test]
    fn a_config_file_may_name_the_transport_grpc_or_kafka() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transport.yaml");
        let load = |yaml: &str| {
            std::fs::write(&path, yaml).unwrap();
            // Only the file may set the transport here.
            temp_env::with_vars(
                [
                    ("DFE_TRANSFORM_VRL_SOURCE_TRANSPORT", None::<&str>),
                    ("DFE_TRANSFORM_VRL_SINK_TRANSPORT", None),
                    ("DFE_TRANSFORM_VRL_SOURCE__TRANSPORT", None),
                    ("DFE_TRANSFORM_VRL_SINK__TRANSPORT", None),
                ],
                || load(Some(path.to_str().unwrap())),
            )
        };

        let direct = load(
            "source:\n  transport: grpc\n  listen: 0.0.0.0:6000\nsink:\n  transport: grpc\n  endpoint: http://dfe-loader:6000\n",
        )
        .unwrap();
        assert_eq!(direct.source.transport, Transport::Direct);
        assert_eq!(direct.sink.transport, Transport::Direct);

        let bus = load(
            "source:\n  transport: kafka\n  topics: [raw]\nsink:\n  transport: kafka\n  topic: enriched\n",
        )
        .unwrap();
        assert_eq!(bus.source.transport, Transport::Bus);
        assert_eq!(bus.sink.transport, Transport::Bus);

        // The file still refuses a name it does not know.
        assert!(load("source:\n  transport: tcp\n").is_err());

        // Written back, a transport always takes its own name.
        assert_eq!(
            serde_json::to_value(direct.source.transport).unwrap(),
            "direct"
        );
        assert_eq!(serde_json::to_value(bus.source.transport).unwrap(), "bus");
    }

    /// A validator reading the emitted schema must take every transport name
    /// the config file reads, each for the transport the file reads it as.
    #[test]
    fn the_emitted_schema_lists_every_transport_name_the_file_reads() {
        let schema = serde_json::to_value(schemars::schema_for!(Config)).unwrap();
        let branches = schema["$defs"]["Transport"]["oneOf"].as_array().unwrap();
        let mut listed = Vec::new();
        for branch in branches {
            let names = branch["enum"].as_array().unwrap();
            let canonical: Transport = serde_json::from_value(names[0].clone()).unwrap();
            assert_eq!(serde_json::to_value(canonical).unwrap(), names[0]);
            for name in names {
                let read: Transport = serde_json::from_value(name.clone()).unwrap();
                assert_eq!(read, canonical, "{name} reads as another transport");
                listed.push(name.as_str().unwrap().to_string());
            }
        }
        listed.sort();
        assert_eq!(listed, ["bus", "direct", "grpc", "kafka"]);
    }

    #[test]
    fn the_emitted_schema_gives_every_dlq_field_this_apps_default() {
        let schema = serde_json::to_value(schemars::schema_for!(Config)).unwrap();
        let defaults = serde_json::to_value(dlq_defaults()).unwrap();
        for (definition, values) in [
            ("DlqConfig", &defaults),
            ("FileDlqConfig", &defaults["file"]),
            ("KafkaDlqConfig", &defaults["kafka"]),
        ] {
            for (name, value) in values.as_object().unwrap() {
                let property = &schema["$defs"][definition]["properties"][name];
                assert_eq!(property.get("default"), Some(value), "{definition}.{name}");
            }
        }
    }

    /// The engine serves this schema to the console, where a marked field
    /// renders as set-or-not and an unmarked one renders its value.
    #[test]
    fn the_emitted_schema_marks_the_password_and_gives_it_no_default() {
        let schema = serde_json::to_value(schemars::schema_for!(Config)).unwrap();
        let password = &schema["$defs"]["SaslConfig"]["properties"]["password"];

        assert_eq!(password["x-scalo-secret"], true, "schema was: {schema}");
        assert_eq!(password["writeOnly"], true);
        assert!(
            password.get("default").is_none(),
            "a secret's default is absent, not a placeholder: {password}"
        );
        assert!(
            !schema.to_string().contains("REDACTED"),
            "the redaction constant must not reach the emitted schema"
        );
    }

    /// Every property whose name reads as a secret carries the secret marker in
    /// the emitted schema, so the next credential field fails here instead of
    /// shipping as plain config. `*_env`, `*_file` and `*_path` hold the name
    /// of a variable or a path, not the value. The exceptions below are
    /// columns and a TLS setting that happen to say `key`, and
    /// the listener TLS secret specs, which name where a PEM lives.
    #[test]
    fn a_secret_named_property_in_the_schema_is_marked_secret() {
        const NOT_A_VALUE: [&str; 5] = [
            "key_columns",
            "key_share",
            "cert_secret",
            "key_secret",
            "ca_secret",
        ];

        fn reads_as_secret(name: &str) -> bool {
            if name.ends_with("_env")
                || name.ends_with("_file")
                || name.ends_with("_path")
                || NOT_A_VALUE.contains(&name)
            {
                return false;
            }
            name.split('_')
                .any(|part| matches!(part, "password" | "secret" | "token" | "key"))
        }

        fn walk(
            node: &serde_json::Value,
            path: &str,
            unmarked: &mut Vec<String>,
            seen: &mut usize,
        ) {
            match node {
                serde_json::Value::Object(map) => {
                    if let Some(serde_json::Value::Object(props)) = map.get("properties") {
                        for (name, prop) in props {
                            let here = format!("{path}.{name}");
                            // An array of secrets marks its items.
                            let marked = prop["x-scalo-secret"] == true
                                || prop["items"]["x-scalo-secret"] == true;
                            if reads_as_secret(name) {
                                *seen += 1;
                                if !marked {
                                    unmarked.push(here.clone());
                                }
                            }
                            walk(prop, &here, unmarked, seen);
                        }
                    }
                    for (key, value) in map {
                        if key != "properties" {
                            walk(value, &format!("{path}.{key}"), unmarked, seen);
                        }
                    }
                }
                serde_json::Value::Array(items) => {
                    for item in items {
                        walk(item, path, unmarked, seen);
                    }
                }
                _ => {}
            }
        }

        let schema = serde_json::to_value(schemars::schema_for!(Config)).unwrap();
        let mut unmarked = Vec::new();
        let mut seen = 0;
        walk(&schema, "", &mut unmarked, &mut seen);
        assert!(
            seen > 0,
            "the walk found no secret-named property, so it checked nothing"
        );
        assert!(
            unmarked.is_empty(),
            "secret-named properties without x-scalo-secret: {unmarked:?}"
        );
    }

    /// A password with no username must not leave the transport on scalo's
    /// plaintext default while the operator believes a credential was supplied.
    #[test]
    fn normalize_enables_sasl_on_a_password_with_no_username() {
        let mut config = Config::default();
        config.source.sasl.password = SensitiveString::new("scram-pass");
        config.sink.sasl.password = SensitiveString::new("scram-pass");

        config.normalize();

        assert!(config.source.sasl.enabled);
        assert!(config.sink.sasl.enabled);
    }
}
