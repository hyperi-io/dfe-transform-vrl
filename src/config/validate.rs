// Project:   dfe-transform-vrl
// File:      src/config/validate.rs
// Purpose:   Configuration validation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration validation.

use scalo::dlq::{DlqMode, DlqRouting};
use scalo::grippo::strmatch::StrMatcher;

use crate::Result;
use crate::config::loader::{
    Config, EnrichmentSourceConfig, EnrichmentTableConfig, MAX_LIMIT_SCALE, SaslConfig,
    SaslMechanism,
};

/// Shortest gap between two reloads of one enrichment table, in seconds.
pub const MIN_REFRESH_INTERVAL_SECS: u64 = 60;

impl Config {
    /// Validate the configuration.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first empty, out-of-range or inconsistent setting.
    pub fn validate(&self) -> Result<()> {
        if self.pipeline.name.is_empty() {
            return Err(crate::Error::Validation(
                "pipeline.name must not be empty".into(),
            ));
        }
        // Source. Structural problems refuse. A valid config with no topics is
        // a transform whose source has not been written yet, which idles
        // instead (see `work_state`).
        if self.source.transport.is_direct() {
            if self.source.listen.parse::<std::net::SocketAddr>().is_err() {
                return Err(crate::Error::Validation(format!(
                    "source.listen must be a bind address on the direct transport (got '{}')",
                    self.source.listen
                )));
            }
        } else {
            if self.source.brokers.is_empty() {
                return Err(crate::Error::Validation(
                    "source.brokers must have at least one broker".into(),
                ));
            }
            if self.source.group_id.is_empty() {
                return Err(crate::Error::Validation(
                    "source.group_id must not be empty".into(),
                ));
            }
        }
        validate_sasl("source.sasl", &self.source.sasl)?;
        validate_librdkafka_options("source", &self.source.librdkafka_options)?;

        // Sink
        if self.sink.transport.is_direct() {
            if self.sink.endpoint.is_empty() {
                return Err(crate::Error::Validation(
                    "sink.endpoint must not be empty on the direct transport".into(),
                ));
            }
        } else {
            if self.sink.brokers.is_empty() {
                return Err(crate::Error::Validation(
                    "sink.brokers must have at least one broker".into(),
                ));
            }
            if self.sink.topic.is_empty() {
                return Err(crate::Error::Validation(
                    "sink.topic must not be empty".into(),
                ));
            }
        }
        validate_sasl("sink.sasl", &self.sink.sasl)?;
        validate_librdkafka_options("sink", &self.sink.librdkafka_options)?;

        validate_kafka_security(self)?;
        validate_dlq(self)?;

        if !(1..=MAX_LIMIT_SCALE).contains(&self.vrl.limit_scale) {
            return Err(crate::Error::Validation(format!(
                "vrl.limit_scale must be from 1 to {MAX_LIMIT_SCALE} (got {})",
                self.vrl.limit_scale
            )));
        }

        for table in &self.enrichment_tables {
            validate_table_kind(table)?;
        }

        // No transforms.dir or transforms.files is no program yet, which idles
        // (see `work_state`) rather than refusing.
        Ok(())
    }

    /// Does this configuration give the transform work?
    ///
    /// Two ways to have none, and both are the same answer: start, stay Ready,
    /// hold no consumer group, and pick up the first config that gives the app
    /// work. On the bus a transform with no topics has nothing to consume. On
    /// the direct transport the listener IS the work. Either way a transform
    /// with no program can only pass records through, which is not what the
    /// source that named it asked for -- and the program arrives after the
    /// instance does, so refusing to boot would crash-loop the wait.
    #[must_use]
    pub fn work_state(&self) -> scalo::lifecycle::WorkState {
        if !self.source.transport.is_direct() && self.source.topics.is_empty() {
            return scalo::lifecycle::WorkState::idle("no source topics configured");
        }
        scalo::lifecycle::WorkState::idle_if(
            crate::engine::compiler::program_count(&self.transforms) == 0,
            "no VRL program in the transforms this config names",
        )
    }
}

/// Refuse an enabled DLQ that no backend can serve: it would hold the first
/// record that fails, and everything behind it, for ever.
fn validate_dlq(config: &Config) -> Result<()> {
    let dlq = crate::pipeline::dead_letter_config(config);
    dlq.validate()
        .map_err(|e| crate::Error::Validation(format!("dlq: {e}")))?;
    if dlq.enabled && dlq.kafka.enabled && dlq.mode != DlqMode::FileOnly {
        return refuse_a_dlq_topic_we_read(config);
    }
    Ok(())
}

/// Refuse a DLQ topic that is also a source topic: a dead letter read back
/// fails again, inside a larger one each time.
fn refuse_a_dlq_topic_we_read(config: &Config) -> Result<()> {
    if config.source.transport.is_direct() {
        return Ok(());
    }
    let kafka = &config.dlq.kafka;
    let sources = &config.source.topics;
    let topics: Vec<String> = match kafka.routing {
        DlqRouting::Common => vec![kafka.resolved_common_topic(crate::pipeline::SERVICE)],
        DlqRouting::PerTable => {
            // The topics a pattern reads, and so the DLQ topics named after
            // them, are only known to the broker.
            if let Some(pattern) = sources.iter().find(|source| source.starts_with('^')) {
                return Err(crate::Error::Validation(format!(
                    "source.topics has the pattern {pattern}, which can read the DLQ topics \
                     dlq.kafka.routing: per_table makes: list the topics, or use common"
                )));
            }
            let named = sources.iter().chain([&config.sink.topic]);
            named
                .filter(|topic| !topic.is_empty())
                .map(|topic| format!("{topic}{}", kafka.topic_suffix))
                .chain([kafka.resolved_common_topic(crate::pipeline::SERVICE)])
                .collect()
        }
    };
    // A pattern this can't read might read the DLQ topic.
    if let Some(pattern) = sources
        .iter()
        .find(|source| source.starts_with('^') && StrMatcher::new(source.as_str()).is_err())
    {
        return Err(crate::Error::Validation(format!(
            "source.topics has the pattern {pattern}, which cannot be checked against the \
             DLQ topic: rewrite it, or list the topics"
        )));
    }
    let read = |topic: &str| sources.iter().any(|source| subscribes(source, topic));
    if let Some(topic) = topics.iter().find(|topic| read(topic)) {
        return Err(crate::Error::Validation(format!(
            "dlq.kafka writes to {topic}, which source.topics reads: name a topic \
             of its own"
        )));
    }
    Ok(())
}

/// Whether a `source.topics` entry reads `topic`. librdkafka takes an entry
/// that starts with `^` as a regex.
fn subscribes(source: &str, topic: &str) -> bool {
    source == topic
        || (source.starts_with('^')
            && StrMatcher::new(source).is_ok_and(|regex| regex.is_match_str(topic)))
}

/// Refuse a setting the table cannot honour: a refresh interval under
/// [`MIN_REFRESH_INTERVAL_SECS`], or `refresh` or `max_bytes` on an MMDB table,
/// whose reader is neither swapped nor sized.
fn validate_table_kind(table: &EnrichmentTableConfig) -> Result<()> {
    if table.max_bytes.is_some()
        && matches!(table.source, Some(EnrichmentSourceConfig::Mmdb { .. }))
    {
        return Err(crate::Error::Validation(format!(
            "enrichment_tables '{}': an mmdb table has no size limit, so remove its max_bytes",
            table.name
        )));
    }
    let Some(refresh) = &table.refresh else {
        return Ok(());
    };
    if refresh.interval_secs < MIN_REFRESH_INTERVAL_SECS {
        return Err(crate::Error::Validation(format!(
            "enrichment_tables '{}': refresh.interval_secs must be at least \
             {MIN_REFRESH_INTERVAL_SECS} (got {})",
            table.name, refresh.interval_secs
        )));
    }
    if matches!(table.source, Some(EnrichmentSourceConfig::Mmdb { .. })) {
        return Err(crate::Error::Validation(format!(
            "enrichment_tables '{}': an mmdb table cannot refresh, so remove its refresh block",
            table.name
        )));
    }
    Ok(())
}

fn validate_sasl(prefix: &str, sasl: &SaslConfig) -> Result<()> {
    if !sasl.enabled {
        return Ok(());
    }
    if SaslMechanism::parse(&sasl.mechanism).is_none() {
        return Err(crate::Error::Validation(format!(
            "{prefix}.mechanism must be one of: plain, scram_sha_256, scram_sha_512 \
             (or PLAIN, SCRAM-SHA-256, SCRAM-SHA-512), got '{}'",
            sasl.mechanism
        )));
    }
    // librdkafka's SCRAM check is a NULL check that an empty string passes, so
    // an enabled block with no credential authenticates against nothing.
    if sasl.username.is_empty() || sasl.password.is_empty() {
        return Err(crate::Error::Validation(format!(
            "{prefix}.username and {prefix}.password must both be set when \
             {prefix}.enabled is true -- an empty credential authenticates \
             against nothing"
        )));
    }
    Ok(())
}

/// Refuse a librdkafka option that carries a credential.
///
/// `librdkafka_options` is a free-form map of plain strings, serialised and
/// shown as they are, so a password in it is neither marked in the schema nor
/// redacted anywhere. The `sasl` block holds the SASL credential as a
/// `SensitiveString`, which is.
fn validate_librdkafka_options(
    prefix: &str,
    options: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    for key in options.keys() {
        let lower = key.to_ascii_lowercase();
        let secret = lower.contains("password")
            || lower.contains("secret")
            || lower.ends_with("key.pem")
            || lower == "sasl.oauthbearer.config";
        if secret {
            return Err(crate::Error::Validation(format!(
                "{prefix}.librdkafka_options.{key} carries a credential in plain text: set a SASL \
                 credential in {prefix}.sasl, where it is redacted, and keep key material in a \
                 file named by the tls block"
            )));
        }
    }
    Ok(())
}

/// Hand the resolved client config to scalo's own Kafka guard.
///
/// It refuses SASL PLAIN on any transport that is not `sasl_ssl`, and under a
/// production app env an unencrypted transport or a disabled certificate check.
/// `KafkaTransport::new` runs the identical check at construction, so this adds
/// no refusal -- it moves the failure to startup validation, where the message
/// names the config key.
fn validate_kafka_security(config: &Config) -> Result<()> {
    let is_production = scalo::env::is_production();
    if !config.source.transport.is_direct() {
        crate::kafka::build_consumer_config(&config.source)
            .validate(is_production)
            .map_err(|e| crate::Error::Validation(format!("source: {e}")))?;
    }
    if !config.sink.transport.is_direct() {
        crate::kafka::build_producer_config(&config.sink, &config.pipeline.name)
            .validate(is_production)
            .map_err(|e| crate::Error::Validation(format!("sink: {e}")))?;
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn minimal_config() -> Config {
        Config {
            pipeline: crate::config::PipelineConfig {
                name: "test".to_string(),
            },
            source: crate::config::SourceConfig {
                brokers: vec!["localhost:9092".to_string()],
                topics: vec!["input".to_string()],
                group_id: "test-group".to_string(),
                ..Default::default()
            },
            sink: crate::config::SinkConfig {
                brokers: vec!["localhost:9092".to_string()],
                topic: "output".to_string(),
                ..Default::default()
            },
            transforms: crate::config::TransformConfig {
                dir: Some("/etc/dfe-transform-vrl/transforms".to_string()),
                files: None,
            },
            ..Default::default()
        }
    }

    #[test]
    fn a_credential_in_librdkafka_options_is_refused() {
        for key in [
            "sasl.password",
            "ssl.key.password",
            "ssl.keystore.password",
            "sasl.oauthbearer.client.secret",
            "ssl.key.pem",
            "sasl.oauthbearer.config",
        ] {
            let mut config = minimal_config();
            config
                .source
                .librdkafka_options
                .insert(key.to_string(), "hunter2".to_string());
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!("source.librdkafka_options.{key}")),
                "{err}"
            );

            let mut config = minimal_config();
            config
                .sink
                .librdkafka_options
                .insert(key.to_string(), "hunter2".to_string());
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!("sink.librdkafka_options.{key}")),
                "{err}"
            );
        }

        let mut config = minimal_config();
        config
            .source
            .librdkafka_options
            .insert("fetch.min.bytes".to_string(), "1".to_string());
        config.validate().unwrap();
    }

    #[test]
    fn test_valid_config() {
        let config = minimal_config();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn the_limit_scale_is_from_1_to_16() {
        for (scale, is_valid) in [(0, false), (1, true), (16, true), (17, false)] {
            let mut config = minimal_config();
            config.vrl.limit_scale = scale;
            assert_eq!(config.validate().is_ok(), is_valid, "{scale}");
        }
    }

    #[test]
    fn test_empty_pipeline_name() {
        let mut config = minimal_config();
        config.pipeline.name = String::new();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_empty_source_brokers() {
        let mut config = minimal_config();
        config.source.brokers.clear();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_empty_sink_topic() {
        let mut config = minimal_config();
        config.sink.topic = String::new();
        assert!(config.validate().is_err());
    }

    /// The chart renders `DFE_TRANSFORM_VRL_TRANSFORMS_DIR` empty until the
    /// source's program is written, so a config naming no transforms is a
    /// transform waiting for its program, not a bad config.
    #[test]
    fn no_transforms_dir_or_files_idles_rather_than_refusing() {
        let mut config = minimal_config();
        config.transforms.dir = None;
        config.transforms.files = None;

        assert!(config.validate().is_ok());
        assert_eq!(
            config.work_state().reason(),
            Some("no VRL program in the transforms this config names")
        );
    }

    #[test]
    fn an_unknown_sasl_mechanism_is_refused() {
        for mechanism in ["GSSAPI", "OAUTHBEARER", "scram-sha-1", ""] {
            let mut config = sasl_config();
            config.source.sasl.mechanism = mechanism.to_string();

            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("source.sasl.mechanism"),
                "{mechanism:?}: expected the mechanism key in the error, got: {err}"
            );
        }
    }

    /// The Kafka Secret carries librdkafka's spelling, so it must validate
    /// beside the config file's own.
    #[test]
    fn both_mechanism_spellings_validate() {
        for mechanism in [
            "PLAIN",
            "SCRAM-SHA-256",
            "SCRAM-SHA-512",
            "plain",
            "scram_sha_256",
            "scram_sha_512",
            "scram-sha-512",
        ] {
            let mut config = sasl_config();
            config.source.sasl.mechanism = mechanism.to_string();
            config.sink.sasl.mechanism = mechanism.to_string();

            assert!(
                config.validate().is_ok(),
                "{mechanism}: {:?}",
                config.validate()
            );
        }
    }

    /// A complete credential on both endpoints, which is what the chart's
    /// Secret supplies through the env.
    fn sasl_config() -> Config {
        let mut config = minimal_config();
        for sasl in [&mut config.source.sasl, &mut config.sink.sasl] {
            sasl.enabled = true;
            sasl.username = "scram-user".to_string();
            sasl.password = scalo::SensitiveString::new("scram-pass");
        }
        config.source.tls.enabled = true;
        config.sink.tls.enabled = true;
        config
    }

    #[test]
    fn a_complete_sasl_credential_validates() {
        assert!(sasl_config().validate().is_ok());
    }

    /// An empty credential passes librdkafka's NULL check, so the pod
    /// authenticates against nothing.
    #[test]
    fn sasl_enabled_with_an_empty_credential_is_refused() {
        for (label, blank) in [("username", true), ("password", false)] {
            let mut config = sasl_config();
            if blank {
                config.source.sasl.username = String::new();
            } else {
                config.source.sasl.password = scalo::SensitiveString::default();
            }

            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("source.sasl.username") && err.contains("source.sasl.password"),
                "an empty {label} must name both keys, got: {err}"
            );
        }
    }

    #[test]
    fn sasl_enabled_with_an_empty_credential_is_refused_on_the_sink_too() {
        let mut config = sasl_config();
        config.sink.sasl.password = scalo::SensitiveString::default();

        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("sink.sasl.password"),
            "expected the sink key in the error, got: {err}"
        );
    }

    /// scalo's guard refuses a PLAIN password on a transport that is not
    /// `sasl_ssl`, and startup validation must reach it before the transport does.
    #[test]
    fn plain_without_tls_is_refused() {
        let mut config = sasl_config();
        config.source.sasl.mechanism = "plain".to_string();
        config.source.tls.enabled = false;

        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("PLAIN") && err.contains("sasl_ssl"),
            "expected scalo's PLAIN-over-plaintext refusal, got: {err}"
        );
    }

    #[test]
    fn plain_over_tls_is_accepted() {
        let mut config = sasl_config();
        config.source.sasl.mechanism = "plain".to_string();
        config.sink.sasl.mechanism = "plain".to_string();

        assert!(config.validate().is_ok());
    }

    /// SCRAM never sends the password in the clear, so it is not gated on TLS.
    #[test]
    fn scram_without_tls_is_accepted() {
        let mut config = sasl_config();
        config.source.tls.enabled = false;
        config.sink.tls.enabled = false;

        assert!(config.validate().is_ok());
    }

    /// A config with topics and one program on disk, which is a working transform.
    fn working_config(dir: &std::path::Path) -> Config {
        std::fs::write(dir.join("100_transform.vrl"), ".marked = true\n").unwrap();
        let mut config = minimal_config();
        config.transforms.dir = Some(dir.display().to_string());
        config
    }

    #[test]
    fn a_config_with_topics_and_a_program_is_active() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            working_config(dir.path()).work_state(),
            scalo::lifecycle::WorkState::Active
        );
    }

    #[test]
    fn no_topics_idles_on_the_topics_reason() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = working_config(dir.path());
        config.source.topics.clear();
        assert_eq!(
            config.work_state().reason(),
            Some("no source topics configured")
        );
    }

    #[test]
    fn a_refresh_block_the_reload_task_cannot_honour_is_refused() {
        use crate::config::RefreshConfig;

        let csv = || EnrichmentSourceConfig::File {
            path: "t.csv".to_string(),
            format: None,
        };
        let mmdb = || EnrichmentSourceConfig::Mmdb {
            path: "geo.mmdb".to_string(),
        };
        let cases = [
            (csv(), Some(60), None, None),
            (csv(), Some(3600), Some(1), None),
            (csv(), Some(59), None, Some("must be at least 60")),
            (csv(), Some(0), None, Some("must be at least 60")),
            (
                mmdb(),
                Some(3600),
                None,
                Some("an mmdb table cannot refresh"),
            ),
            (mmdb(), None, Some(1), Some("remove its max_bytes")),
        ];
        for (source, interval_secs, max_bytes, want_error) in cases {
            let mut config = minimal_config();
            config.enrichment_tables = vec![EnrichmentTableConfig {
                name: "t".to_string(),
                source: Some(source.clone()),
                refresh: interval_secs.map(|interval_secs| RefreshConfig { interval_secs }),
                max_bytes,
                ..Default::default()
            }];
            let got = config.validate();
            match want_error {
                None => got.unwrap(),
                Some(text) => {
                    let err = got.unwrap_err().to_string();
                    assert!(
                        err.contains("'t'") && err.contains(text),
                        "{source:?}: {err}"
                    );
                }
            }
        }

        let mut config = minimal_config();
        config.enrichment_tables = vec![EnrichmentTableConfig {
            name: "geo".to_string(),
            source: Some(mmdb()),
            refresh: None,
            ..Default::default()
        }];
        config.validate().unwrap();
    }

    #[test]
    fn an_enabled_dlq_needs_a_backend_its_mode_can_use() {
        use crate::config::Transport::{Bus, Direct};
        use scalo::io::RotatedNaming::{Numbered, Stamped};

        // Mode, a transport on the bus, Kafka enabled, files enabled, accepted.
        let cases = [
            (DlqMode::Cascade, true, true, true, true),
            (DlqMode::Cascade, true, true, false, true),
            (DlqMode::Cascade, true, false, false, false),
            (DlqMode::Cascade, false, true, true, true),
            (DlqMode::Cascade, false, true, false, false),
            (DlqMode::FanOut, false, true, false, false),
            (DlqMode::FanOut, true, false, true, true),
            (DlqMode::FileOnly, false, true, true, true),
            (DlqMode::FileOnly, true, true, false, false),
            (DlqMode::KafkaOnly, true, true, false, true),
            (DlqMode::KafkaOnly, true, false, true, false),
            (DlqMode::KafkaOnly, false, true, true, false),
        ];
        let both = cases.map(|(mode, bus, kafka, file, accepted)| {
            let transport = if bus { Bus } else { Direct };
            (mode, (transport, transport), kafka, file, accepted)
        });
        // One transport on the bus is enough for the Kafka backend.
        let one_sided = [(Direct, Bus), (Bus, Direct)]
            .map(|sides| (DlqMode::KafkaOnly, sides, true, false, true));
        // Numbered names with the default gzip, which the files refuse.
        let numbered = [
            (DlqMode::FileOnly, (Direct, Direct), true, true, false),
            (DlqMode::Cascade, (Direct, Direct), true, true, false),
            (DlqMode::Cascade, (Bus, Bus), true, true, true),
            (DlqMode::KafkaOnly, (Bus, Bus), true, true, true),
        ];
        let stamped = both.into_iter().chain(one_sided);
        for (case, naming) in stamped
            .map(|case| (case, Stamped))
            .chain(numbered.map(|case| (case, Numbered)))
        {
            let (mode, (source, sink), kafka, file, accepted) = case;
            let mut config = minimal_config();
            config.source.transport = source;
            config.source.listen = "0.0.0.0:6000".to_string();
            config.sink.transport = sink;
            config.sink.endpoint = "http://dfe-loader:6000".to_string();
            config.dlq.mode = mode;
            config.dlq.kafka.enabled = kafka;
            config.dlq.file.enabled = file;
            config.dlq.file.write.naming = naming;
            assert_eq!(config.validate().is_ok(), accepted, "{case:?} {naming:?}");

            config.dlq.enabled = false;
            assert!(
                config.validate().is_ok(),
                "a disabled DLQ needs none: {case:?}"
            );
        }
    }

    #[test]
    fn a_dlq_topic_the_source_reads_is_refused() {
        for (source, routing, common, suffix, accepted) in [
            ("in", DlqRouting::Common, Some("errors"), ".dlq", true),
            ("in", DlqRouting::Common, Some("in"), ".dlq", false),
            ("in", DlqRouting::PerTable, None, ".dlq", true),
            ("in", DlqRouting::PerTable, None, "", false),
            ("out.dlq", DlqRouting::PerTable, None, ".dlq", false),
            (
                "dfe_transform_dlq",
                DlqRouting::PerTable,
                Some("dfe_transform_dlq"),
                ".dlq",
                false,
            ),
            ("^events", DlqRouting::PerTable, None, ".dlq", false),
            (
                "^dlq_.*",
                DlqRouting::Common,
                Some("dlq_all"),
                ".dlq",
                false,
            ),
            (
                "^dlq_.*_land$",
                DlqRouting::Common,
                Some("dlq_all"),
                ".dlq",
                true,
            ),
        ] {
            let mut config = minimal_config();
            config.source.topics = vec![source.to_string()];
            config.sink.topic = "out".to_string();
            config.dlq.kafka.routing = routing;
            config.dlq.kafka.common_topic = common.map(str::to_string);
            config.dlq.kafka.topic_suffix = suffix.to_string();
            assert_eq!(
                config.validate().is_ok(),
                accepted,
                "{source} {routing:?} {common:?} {suffix:?}"
            );
            config.dlq.mode = DlqMode::FileOnly;
            assert!(config.validate().is_ok(), "files name no topic");
        }
    }

    #[test]
    fn only_a_topic_read_into_a_kafka_dlq_is_a_loop() {
        use crate::config::Transport::{Bus, Direct};

        for (transport, kafka, accepted) in
            [(Bus, true, false), (Direct, true, true), (Bus, false, true)]
        {
            let mut config = minimal_config();
            config.source.transport = transport;
            config.source.listen = "0.0.0.0:6000".to_string();
            // The DLQ topic is not the first one read.
            config.source.topics = vec!["in".to_string(), "dfe_transform_dlq".to_string()];
            config.dlq.kafka.enabled = kafka;
            assert_eq!(
                config.validate().is_ok(),
                accepted,
                "{transport:?}, kafka {kafka}"
            );
        }
    }

    #[test]
    fn a_source_pattern_the_loop_guard_cannot_read_is_refused_by_name() {
        let mut config = minimal_config();
        config.source.topics = vec!["^events_(".to_string()];
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("^events_("), "{err}");
    }

    #[test]
    fn an_empty_transforms_directory_idles_rather_than_refusing() {
        // The program arrives after the instance does, so an empty directory is
        // no work rather than a bad config.
        let dir = tempfile::tempdir().unwrap();
        let mut config = minimal_config();
        config.transforms.dir = Some(dir.path().display().to_string());

        assert!(config.validate().is_ok());
        assert_eq!(
            config.work_state().reason(),
            Some("no VRL program in the transforms this config names")
        );
    }

    #[test]
    fn a_transforms_directory_that_is_not_there_yet_idles_too() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = minimal_config();
        config.transforms.dir = Some(dir.path().join("not-written-yet").display().to_string());

        assert!(config.work_state().is_idle());

        let program = dir.path().join("listed.vrl");
        std::fs::write(&program, ".marked = true\n").unwrap();
        config.transforms.files = Some(vec![program.display().to_string()]);
        assert!(config.work_state().is_idle(), "the folder is still missing");
    }

    /// The load runs and names the folder and the system's reason.
    fn assert_unlistable(dir: &std::path::Path, reason: std::io::ErrorKind) {
        let mut config = minimal_config();
        let dir = dir.display().to_string();
        config.transforms.dir = Some(dir.clone());

        assert_eq!(config.work_state(), scalo::lifecycle::WorkState::Active);
        let error = crate::engine::compiler::load_vrl_source(&config.transforms).unwrap_err();
        let error = error.to_string();
        let system = std::fs::read_dir(&dir).unwrap_err();
        assert_eq!(system.kind(), reason);
        assert!(error.contains(&dir), "{error}");
        assert!(error.contains(&system.to_string()), "{error}");
    }

    #[test]
    fn a_transforms_directory_that_is_a_file_is_an_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        assert_unlistable(file.path(), std::io::ErrorKind::NotADirectory);
    }

    #[cfg(unix)]
    #[test]
    fn a_transforms_directory_we_may_not_read_is_an_error() {
        use std::os::unix::fs::PermissionsExt;

        let parent = tempfile::tempdir().unwrap();
        let inside = parent.path().join("transforms");
        std::fs::create_dir(&inside).unwrap();
        std::fs::write(inside.join("100_transform.vrl"), ".marked = true\n").unwrap();
        let mode = |path: &std::path::Path, mode: u32| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };

        mode(&inside, 0o000);
        // Root reads every folder.
        if std::fs::read_dir(&inside).is_err() {
            assert_unlistable(&inside, std::io::ErrorKind::PermissionDenied);
            mode(&inside, 0o700);
            mode(parent.path(), 0o000);
            assert_unlistable(&inside, std::io::ErrorKind::PermissionDenied);
        }
        mode(parent.path(), 0o700);
        mode(&inside, 0o700);
    }

    #[test]
    fn a_program_written_into_the_directory_turns_the_gate() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = minimal_config();
        config.transforms.dir = Some(dir.path().display().to_string());
        assert!(config.work_state().is_idle());

        std::fs::write(dir.path().join("100_transform.vrl"), ".marked = true\n").unwrap();

        assert_eq!(config.work_state(), scalo::lifecycle::WorkState::Active);
    }

    #[test]
    fn a_direct_transform_with_no_program_still_idles() {
        // The listener is the work on direct, but a pass-through is not what the
        // source that named a transform asked for.
        let dir = tempfile::tempdir().unwrap();
        let mut config = minimal_config();
        config.source.transport = crate::config::Transport::Direct;
        config.source.listen = "0.0.0.0:6000".to_string();
        config.sink.transport = crate::config::Transport::Direct;
        config.sink.endpoint = "http://dfe-loader:6000".to_string();
        config.transforms.dir = Some(dir.path().display().to_string());

        assert!(config.work_state().is_idle());
    }
}
