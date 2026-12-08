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
//! transform files and enrichment tables. scalo's own sections are not in here
//! -- see [`SCALO_CASCADE_SECTIONS`].

use std::collections::BTreeMap;
use std::path::Path;

use scalo::SensitiveString;
use scalo::transport::AcknowledgementsConfig;
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::Result;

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
/// It owns `pipeline`, `source`, `sink`, `transforms`, `enrichment_tables` and
/// `dlq`.
/// scalo's own sections -- `metrics`, `logger`, `memory`, `scaling`,
/// `worker_pool`, `batch_processing`, `self_regulation`, `version_check`,
/// `otel_tracing` --
/// may sit beside them: scalo's cascade reads the same file as its settings
/// layer, and its env layer outranks the file. [`SCALO_CASCADE_SECTIONS`] lists
/// them, and [`warn_unreachable_scalo_settings`] warns for one in a
/// working-directory `config.yaml` read without `--config`, which scalo never
/// sees.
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
/// - `dlq.*` -- the dead-letter queue is spawned at startup
///
/// ## Accepted but not applied
///
/// [`Config::inert_settings`] is the list, and the wrapper warns at startup for
/// each one a deployment has actually set.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    pub pipeline: PipelineConfig,
    pub source: SourceConfig,
    pub sink: SinkConfig,
    pub transforms: TransformConfig,
    #[serde(default)]
    pub enrichment_tables: Vec<EnrichmentTableConfig>,
    /// Where a record the sink refuses for good goes: one over the sink's
    /// size ceiling, or matched by an outbound `dlq` filter. scalo's type
    /// verbatim. The default writes NDJSON files under `/var/spool/scalo/dlq`,
    /// which the deployment contract declares writable. With `enabled: false`
    /// such a record is dropped and counted on
    /// `pipeline_dead_letters_dropped_total`.
    pub dlq: scalo::dlq::DlqConfig,
}

/// Enrichment table configuration.
///
/// Supports two config formats:
/// - **New (tagged):** `source` field with type-tagged enum (`file`, `mmdb`, `stix`, `sqlite`)
/// - **Legacy (flat):** `path` + `key_columns` only (treated as `File` with auto format detection)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, schemars::JsonSchema)]
#[serde(default)]
pub struct EnrichmentTableConfig {
    /// Table name used in VRL: `get_enrichment_table_record("name", ...)`.
    pub name: String,
    /// Path to enrichment data file (legacy flat format -- kept for backwards compat).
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
    /// Events per transform batch.
    pub batch_size: usize,
    /// Max wait (ms) for a full batch before processing a partial batch.
    pub batch_timeout_ms: u64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            name: "default".to_string(),
            batch_size: 1000,
            batch_timeout_ms: 100,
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
    pub commit_interval_ms: u32,
    /// librdkafka statistics emission interval (ms). 0 = disabled.
    /// The statistics carry the broker RTT, consumer lag and queue depth
    /// metrics on `/metrics`, and the lag `/scaling/pressure` reports, so 0
    /// leaves the KEDA lag signal at zero.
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
            commit_interval_ms: 5_000,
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
    /// Event field path for Kafka partition key (e.g., ".`org_id`").
    pub key_field: String,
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
    /// `librdkafka_options.message.timeout.ms` overrides the cap.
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
            key_field: String::new(),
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

// =============================================================================
// scalo's own config sections
// =============================================================================

/// Top-level sections that scalo's cascade resolves, not [`Config`].
///
/// [`crate::cli`] seeds that cascade with the `--config` file as its settings
/// layer, so a section listed here takes effect from that file, read once at
/// startup. The env layer outranks the file, hence the paired variable.
///
/// Without `--config` the wrapper reads a `config.yaml` from the working
/// directory ([`working_dir_config_file`]), and scalo does not: it finds files
/// there by fixed base name (`defaults.yaml`, `settings.yaml`,
/// `settings.{env}.yaml`), so a section listed here reaches nothing from it.
pub const SCALO_CASCADE_SECTIONS: &[(&str, &str)] = &[
    ("metrics", "METRICS_ADDR, or DFE_TRANSFORM_VRL_METRICS__*"),
    (
        "logger",
        "LOG_LEVEL / LOG_FORMAT, or DFE_TRANSFORM_VRL_LOGGER__*",
    ),
    (
        "memory",
        "DFE_TRANSFORM_VRL_MEMORY_LIMIT_BYTES / _PRESSURE_THRESHOLD / _CGROUP_HEADROOM, \
         or DFE_TRANSFORM_VRL_MEMORY__*",
    ),
    ("scaling", "DFE_TRANSFORM_VRL_SCALING__*"),
    ("worker_pool", "DFE_TRANSFORM_VRL_WORKER_POOL__*"),
    ("batch_processing", "DFE_TRANSFORM_VRL_BATCH_PROCESSING__*"),
    ("self_regulation", "DFE_TRANSFORM_VRL_SELF_REGULATION__*"),
    ("version_check", "DFE_TRANSFORM_VRL_VERSION_CHECK__*"),
    ("otel_tracing", "DFE_TRANSFORM_VRL_OTEL_TRACING__*"),
];

/// Warn for each [`SCALO_CASCADE_SECTIONS`] entry a deployment has aimed at
/// and missed.
///
/// The two ways to miss are writing the section into a working-directory
/// `config.yaml` read without `--config`, and spelling its env var with one
/// underscore where the cascade splits on two. A section in a file passed with
/// `--config` is applied, so it draws no warning. Re-reads the file rather than
/// threading the raw YAML through [`Config`]: once, at startup, and only to
/// report.
pub fn warn_unreachable_scalo_settings(config_path: Option<&str>) {
    // Only the working-directory fallback is read by the wrapper alone.
    if config_path.is_none()
        && let Some(path) = working_dir_config_file()
        && let Ok(serde_json::Value::Object(map)) =
            scalo::yaml::from_path::<serde_json::Value>(path, scalo::yaml::Profile::Config)
    {
        for (section, instead) in SCALO_CASCADE_SECTIONS {
            if map.contains_key(*section) {
                tracing::warn!(
                    section = section,
                    instead = instead,
                    path = path,
                    "config section belongs to the scalo cascade, which reads a file \
                     passed with --config but not one found in the working directory \
                     -- the values in it are not applied"
                );
            }
        }
    }

    for (env_var, instead) in single_underscore_misses(std::env::vars().map(|(name, _)| name)) {
        tracing::warn!(
            env_var = env_var,
            instead = instead,
            "env var needs a double underscore after the section to \
             nest into the scalo cascade -- as spelled it is not applied"
        );
    }
}

/// Flat single-underscore names scalo reads for a [`SCALO_CASCADE_SECTIONS`]
/// section beside its double-underscore form, so they are not misspellings.
const FLAT_CASCADE_ENV: &[&str] = &[
    "MEMORY_LIMIT_BYTES",
    "MEMORY_PRESSURE_THRESHOLD",
    "MEMORY_CGROUP_HEADROOM",
];

/// The env names in `names` that aim at a [`SCALO_CASCADE_SECTIONS`] section
/// with one underscore where the cascade splits on two, each with what to set
/// instead.
///
/// `Env::prefixed("DFE_TRANSFORM_VRL_").split("__")` strips the prefix and then
/// needs a DOUBLE underscore to nest, so `DFE_TRANSFORM_VRL_METRICS_ADDRESS`
/// becomes the flat key `metrics_address` and matches no section.
fn single_underscore_misses(names: impl Iterator<Item = String>) -> Vec<(String, &'static str)> {
    let mut misses = Vec::new();
    for name in names {
        let flat = FLAT_CASCADE_ENV
            .iter()
            .any(|known| name == format!("{ENV_PREFIX}_{known}"));
        if flat {
            continue;
        }
        for (section, instead) in SCALO_CASCADE_SECTIONS {
            let single = format!("{ENV_PREFIX}_{}_", section.to_uppercase());
            let double = format!("{single}_");
            if name.starts_with(&single) && !name.starts_with(&double) {
                misses.push((name.clone(), *instead));
            }
        }
    }
    misses
}

// =============================================================================
// Settings the wrapper accepts but does not apply
// =============================================================================

/// A setting the config schema accepts, that parses, and that reaches nothing.
///
/// An entry here makes the wrapper warn at startup when a deployment sets it,
/// and gives `every_inert_setting_is_detectable` a surface to walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InertSetting {
    /// Dotted key, spelled as a deployment writes it.
    pub key: &'static str,
    /// What it fails to reach.
    pub why: &'static str,
    /// The key that does the job, where one exists.
    pub instead: Option<&'static str>,
}

/// Every setting in that state. See [`Config::inert_settings`].
pub const INERT_SETTINGS: &[InertSetting] = &[
    InertSetting {
        key: "pipeline.batch_size",
        why: "the batch engine is built by the scalo runtime before run_service, \
              and takes its chunk size from batch_processing.max_chunk_size",
        instead: Some("batch_processing.max_chunk_size"),
    },
    InertSetting {
        key: "pipeline.batch_timeout_ms",
        why: "the governed engine driver has no partial-batch timer -- it blocks \
              on the consumer and processes whatever the fetch returned",
        instead: None,
    },
    InertSetting {
        key: "sink.key_field",
        why: "the producer's key argument carries the destination topic, not a \
              partition key, so no key is derived from the event (scalo-rs#78)",
        instead: None,
    },
    InertSetting {
        key: "source.commit_interval_ms",
        why: "the production profile disables librdkafka auto-commit -- the \
              engine commits at the at-least-once barrier after each sink ack",
        instead: None,
    },
];

// =============================================================================
// Config loading cascade -- uses scalo flat_env helpers
// =============================================================================

use scalo::config::flat_env::{
    ApplyFlatEnv, Normalize, flat_env_list, flat_env_string, flat_env_string_sensitive,
};

/// The prefix of every env var this app reads, before the `_` that joins a setting.
pub const ENV_PREFIX: &str = "DFE_TRANSFORM_VRL";

/// The `config.yaml` or `config.yml` in the working directory, which the
/// wrapper reads when no `--config` names a file.
#[must_use]
pub fn working_dir_config_file() -> Option<&'static str> {
    ["config.yaml", "config.yml"]
        .into_iter()
        .find(|path| Path::new(path).exists())
}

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
        if let Some(v) = flat_env_string(prefix, "SINK_KEY_FIELD") {
            self.sink.key_field = v;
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
    /// Load configuration with full cascade.
    ///
    /// Priority (highest to lowest):
    ///   1. CLI args (handled by caller)
    ///   2. Flat env overrides (`DFE_TRANSFORM_VRL_SOURCE_BROKERS`, etc.)
    ///   3. Figment env vars with `__` nesting (`DFE_TRANSFORM_VRL_SOURCE__BROKERS`)
    ///   4. `.env` file: the binary's `load_config` seeds scalo's cascade first,
    ///      which reads `./.env` and no parent directory's
    ///   5. Config YAML file
    ///   6. Hard-coded defaults
    ///
    /// # Errors
    ///
    /// Returns an error when the config file cannot be read or parsed, or an environment override does not deserialise.
    pub fn load(config_path: Option<&str>) -> Result<Self> {
        let mut config = Self::default();

        if let Some(path) = config_path {
            // Explicit `--config <path>` MUST exist. The previous behaviour
            // (silent fallback to defaults) hid mount-path typos and surfaced
            // as misleading "sink.topic must not be empty" validation
            // errors several stages later. See GH issue #9.
            if !Path::new(path).exists() {
                return Err(crate::Error::Config(format!(
                    "config file not found: {path}"
                )));
            }
            let content = std::fs::read_to_string(path)
                .map_err(|e| crate::Error::Config(format!("failed to read {path}: {e}")))?;
            config = scalo::yaml::from_str(&content, path, scalo::yaml::Profile::Config)?;
            debug!(path, "loaded configuration file");
        } else if let Some(path) = working_dir_config_file() {
            // No --config: lenient fallback search in CWD.
            let content = std::fs::read_to_string(path)
                .map_err(|e| crate::Error::Config(format!("failed to read {path}: {e}")))?;
            config = scalo::yaml::from_str(&content, path, scalo::yaml::Profile::Config)?;
            debug!(path, "loaded configuration file");
        }

        // Figment env (double-underscore nesting). The round-trip serialises the
        // file-sourced config, so without `expose_during` a SensitiveString
        // password is replaced by the redaction constant here.
        config = scalo::expose_during(|| {
            use figment::Figment;
            use figment::providers::{Env, Serialized};

            Figment::from(Serialized::defaults(&config))
                .merge(Env::prefixed(&format!("{ENV_PREFIX}_")).split("__"))
                .extract::<Self>()
                .map_err(|e| crate::Error::Config(e.to_string()))
        })?;

        // Flat env overrides (single-underscore, K8s-friendly)
        config.apply_flat_env(ENV_PREFIX);

        // Normalise (infer implied settings)
        config.normalize();

        // Register in global config registry (enables /config endpoint dump with redaction)
        config.register_sections();

        Ok(config)
    }

    /// The [`INERT_SETTINGS`] this config has actually moved off their defaults.
    ///
    /// A deployment that leaves one alone is not told about it. One that has
    /// turned the dial is.
    #[must_use]
    pub fn inert_settings(&self) -> Vec<InertSetting> {
        let default = Self::default();
        INERT_SETTINGS
            .iter()
            .copied()
            .filter(|setting| match setting.key {
                "pipeline.batch_size" => self.pipeline.batch_size != default.pipeline.batch_size,
                "pipeline.batch_timeout_ms" => {
                    self.pipeline.batch_timeout_ms != default.pipeline.batch_timeout_ms
                }
                "sink.key_field" => !self.sink.key_field.is_empty(),
                "source.commit_interval_ms" => {
                    self.source.commit_interval_ms != default.source.commit_interval_ms
                }
                // An entry with no arm here is unreportable;
                // `every_inert_setting_is_detectable` fails on it at test time.
                _ => false,
            })
            .collect()
    }

    /// Warn once per inert setting a deployment has set.
    pub fn warn_inert_settings(&self) {
        for setting in self.inert_settings() {
            tracing::warn!(
                key = setting.key,
                instead = setting
                    .instead
                    .unwrap_or("nothing -- the capability is absent"),
                "config setting is accepted but not applied: {}",
                setting.why
            );
        }
    }

    /// Register all config sections in the global config registry.
    ///
    /// Enables redacted config dump via `registry::dump_effective()` and
    /// change notifications via `registry::on_change()`. Called after load
    /// and after each hot-reload.
    pub fn register_sections(&self) {
        use scalo::config::registry;
        registry::register("pipeline", &self.pipeline);
        registry::register("source", &self.source);
        registry::register("sink", &self.sink);
        registry::register("transforms", &self.transforms);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    /// Turn each dial in turn and confirm the setting is reported.
    ///
    /// Walks [`INERT_SETTINGS`] rather than naming the keys, so an entry added
    /// without a matching arm in [`Config::inert_settings`] fails here rather
    /// than going unreported at runtime.
    #[test]
    fn every_inert_setting_is_detectable() {
        for setting in INERT_SETTINGS {
            let mut config = Config::default();
            match setting.key {
                "pipeline.batch_size" => config.pipeline.batch_size += 1,
                "pipeline.batch_timeout_ms" => config.pipeline.batch_timeout_ms += 1,
                "sink.key_field" => config.sink.key_field = ".org_id".to_string(),
                "source.commit_interval_ms" => config.source.commit_interval_ms += 1,
                other => panic!(
                    "INERT_SETTINGS carries `{other}` but this test does not know \
                     how to set it -- add an arm here and in Config::inert_settings"
                ),
            }
            let reported = config.inert_settings();
            assert!(
                reported.contains(setting),
                "setting `{}` was turned but inert_settings() did not report it; \
                 reported: {:?}",
                setting.key,
                reported.iter().map(|s| s.key).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn inert_settings_are_silent_on_an_untouched_config() {
        assert!(
            Config::default().inert_settings().is_empty(),
            "a deployment that has not turned an inert dial must not be warned"
        );
    }

    /// No [`SCALO_CASCADE_SECTIONS`] name may also be a [`Config`] field.
    ///
    /// The two are read by different cascades. A name in both puts the
    /// wrapper's copy in the derived schema while scalo resolves its own, so
    /// the documented field and the effective one drift apart unnoticed.
    #[test]
    fn scalo_sections_do_not_collide_with_config_fields() {
        let config = serde_json::to_value(Config::default()).unwrap();
        let fields = config.as_object().unwrap();
        for (section, _) in SCALO_CASCADE_SECTIONS {
            assert!(
                !fields.contains_key(*section),
                "`{section}` is both a Config field and a scalo cascade section"
            );
        }
    }

    #[test]
    fn single_underscore_env_misses_name_the_section_to_use() {
        let names = [
            "DFE_TRANSFORM_VRL_MEMORY_LIMIT",
            "DFE_TRANSFORM_VRL_SCALING_ENABLED",
            "DFE_TRANSFORM_VRL_MEMORY__LIMIT_BYTES",
            "DFE_TRANSFORM_VRL_PIPELINE_NAME",
            "UNRELATED_MEMORY_X",
        ];
        let found = single_underscore_misses(names.into_iter().map(String::from));
        let flagged: Vec<&str> = found.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            flagged,
            [
                "DFE_TRANSFORM_VRL_MEMORY_LIMIT",
                "DFE_TRANSFORM_VRL_SCALING_ENABLED"
            ]
        );
    }

    /// scalo's memory guard reads these single-underscore names itself.
    #[test]
    fn the_flat_memory_env_names_are_not_misspellings() {
        let names = FLAT_CASCADE_ENV.iter().map(|k| format!("{ENV_PREFIX}_{k}"));
        assert_eq!(single_underscore_misses(names), Vec::new());
    }

    #[test]
    fn default_config_has_sensible_defaults() {
        let config = Config::default();
        assert_eq!(config.pipeline.name, "default");
        assert_eq!(config.pipeline.batch_size, 1000);
        assert_eq!(config.pipeline.batch_timeout_ms, 100);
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

    #[test]
    fn load_from_yaml_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.yaml");

        std::fs::write(
            &path,
            r#"
pipeline:
  name: "test-pipeline"
  batch_size: 5000
source:
  brokers: ["kafka-1:9092", "kafka-2:9092"]
  topics: ["events"]
  group_id: "test-group"
sink:
  brokers: ["kafka-1:9092"]
  topic: "output"
  key_field: ".tenant_id"
"#,
        )
        .unwrap();

        let config = Config::load(Some(path.to_str().unwrap())).unwrap();
        assert_eq!(config.pipeline.name, "test-pipeline");
        assert_eq!(config.pipeline.batch_size, 5000);
        assert_eq!(config.source.brokers, vec!["kafka-1:9092", "kafka-2:9092"]);
        assert_eq!(config.source.topics, vec!["events"]);
        assert_eq!(config.sink.topic, "output");
        assert_eq!(config.sink.key_field, ".tenant_id");
    }

    #[test]
    fn load_missing_explicit_path_returns_file_not_found() {
        // GH issue #9: explicit `--config <path>` MUST fail-fast with a
        // clear "config file not found" error. The previous behaviour
        // (silent fallback to defaults) hid mount-path typos and surfaced
        // as misleading "sink.topic must not be empty" validation errors
        // several stages downstream.
        let err = Config::load(Some("/nonexistent/path.yaml")).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("config file not found"),
            "error must say 'config file not found', got: {msg}"
        );
        assert!(
            msg.contains("/nonexistent/path.yaml"),
            "error must include the actual missing path, got: {msg}"
        );
    }

    #[test]
    fn load_no_path_with_no_cwd_config_returns_defaults() {
        // No --config arg AND no config.yaml/.yml in CWD -> defaults.
        // This path stays lenient (only explicit --config requires
        // existence per GH#9).
        let tmp = tempfile::tempdir().unwrap();
        let prev_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(tmp.path()).unwrap();
        // `load` reads the process environment, so it runs under temp_env's
        // lock -- otherwise a flat-env test's override window supplies the
        // name this asserts is a default.
        let config = temp_env::with_var("DFE_TRANSFORM_VRL_PIPELINE_NAME", None::<&str>, || {
            Config::load(None)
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
            || Config::load(None),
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
        assert_eq!(config.pipeline.batch_size, deserialized.pipeline.batch_size);
        assert_eq!(config.source.group_id, deserialized.source.group_id);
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
    // `Config::load()` -- load touches the CWD and the global config registry,
    // so it is order-dependent under a parallel harness.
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
            ("DFE_TRANSFORM_VRL_SINK_KEY_FIELD", Some(".tenant_id")),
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
        assert_eq!(config.sink.key_field, ".tenant_id");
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

    /// The figment round-trip serialises the file-sourced config, so without
    /// `expose_during` the password arrives at the broker as the constant.
    #[test]
    fn a_password_from_the_config_file_survives_the_figment_round_trip() {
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

        let config = Config::load(Some(path.to_str().unwrap())).unwrap();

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
                || Config::load(Some(path.to_str().unwrap())),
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
    /// columns, field paths and a TLS setting that happen to say `key`, and
    /// the listener TLS secret specs, which name where a PEM lives.
    #[test]
    fn a_secret_named_property_in_the_schema_is_marked_secret() {
        const NOT_A_VALUE: [&str; 6] = [
            "key_field",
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
