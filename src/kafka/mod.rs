// Project:   dfe-transform-vrl
// File:      src/kafka/mod.rs
// Purpose:   Kafka consumer and producer via scalo transport-kafka
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka transport layer using scalo `transport-kafka`.
//!
//! Wraps scalo's `KafkaTransport` to provide the consume/produce/commit
//! cycle.

use std::collections::HashMap;

use scalo::kafka_config::KafkaSource;
use scalo::transport::kafka::{KafkaConfig, KafkaProfile};

use crate::config;

/// The most one fetch asks for. A larger record still arrives.
const FETCH_BYTES: i32 = 1_048_576;
const MESSAGE_MAX: &str = "message.max.bytes";

/// Build a `KafkaConfig` for the consumer from our source config.
pub fn build_consumer_config(source: &config::SourceConfig) -> KafkaConfig {
    // Consumer profile: a non-empty group + topics is the consumer shape.
    let mut kafka_config = KafkaConfig {
        profile: KafkaProfile::Production,
        brokers: source.brokers.clone(),
        group: source.group_id.clone(),
        client_id: "dfe-transform-vrl-consumer".to_string(),
        topics: source.topics.clone(),
        auto_offset_reset: source.auto_offset_reset.clone(),
        session_timeout_ms: source.session_timeout_ms,
        allow_insecure_transport: source.allow_insecure_transport,
        ..KafkaConfig::production()
    };

    apply_sasl_tls(&mut kafka_config, &source.sasl, &source.tls);

    // Fetch from Kafka in small blocks.
    kafka_config.sizing.consumer.fetch_max_bytes = Some(FETCH_BYTES);
    kafka_config.sizing.consumer_librdkafka.extend([
        (
            "queued.max.messages.kbytes".to_string(),
            prefetch_queue_kib(source.max_buffer_bytes).to_string(),
        ),
        ("fetch.queue.backoff.ms".to_string(), "50".to_string()),
    ]);

    // Always written: scalo sets 5000 when the key is absent, so 0 must be sent to turn statistics off.
    kafka_config.librdkafka_overrides.insert(
        "statistics.interval.ms".to_string(),
        source.statistics_interval_ms.to_string(),
    );

    for (k, v) in &source.librdkafka_options {
        kafka_config
            .librdkafka_overrides
            .insert(k.clone(), v.clone());
    }
    // librdkafka refuses a client whose `message.max.bytes` is over its `fetch.max.bytes`.
    let fetch = source.librdkafka_options.get("fetch.max.bytes");
    kafka_config.librdkafka_overrides.insert(
        MESSAGE_MAX.to_string(),
        fetch.cloned().unwrap_or_else(|| FETCH_BYTES.to_string()),
    );

    kafka_config
}

/// `max_buffer_bytes` in KiB, inside librdkafka's `1..=2097151` range for
/// `queued.max.messages.kbytes`.
fn prefetch_queue_kib(max_buffer_bytes: u64) -> u64 {
    (max_buffer_bytes / 1024).clamp(1, 2_097_151)
}

/// Build a `KafkaConfig` for the producer from our sink config.
///
/// The producer uses the same `KafkaTransport` but only the `send()` path.
/// We configure it as a separate transport instance with sink brokers/auth.
pub fn build_producer_config(sink: &config::SinkConfig, pipeline_name: &str) -> KafkaConfig {
    // Producer profile: built through `KafkaTransport::sender`, so no consumer
    // and no subscription. The `topics` list is the produce destination.
    let mut kafka_config = KafkaConfig {
        profile: KafkaProfile::Production,
        brokers: sink.brokers.clone(),
        group: String::new(),
        client_id: format!("dfe-transform-vrl-producer-{pipeline_name}"),
        topics: vec![sink.topic.clone()],
        allow_insecure_transport: sink.allow_insecure_transport,
        ..KafkaConfig::production()
    };

    let mut overrides = HashMap::new();
    overrides.insert("compression.type".to_string(), sink.compression.clone());
    overrides.insert(
        "message.timeout.ms".to_string(),
        sink.message_timeout_ms.to_string(),
    );
    overrides.insert(
        "queue.buffering.max.kbytes".to_string(),
        (sink.max_buffer_bytes / 1024).to_string(),
    );

    // librdkafka reads both names as one setting, so the operator's wins alone.
    for (ours, alias) in [
        ("message.timeout.ms", "delivery.timeout.ms"),
        ("compression.type", "compression.codec"),
    ] {
        if sink.librdkafka_options.contains_key(alias) {
            overrides.remove(ours);
        }
    }
    for (k, v) in &sink.librdkafka_options {
        overrides.insert(k.clone(), v.clone());
    }

    kafka_config.librdkafka_overrides = overrides;
    // After the overrides are set, so skip_verify's certificate override survives.
    apply_sasl_tls(&mut kafka_config, &sink.sasl, &sink.tls);
    kafka_config
}

/// Derive a `KafkaSource` from the first configured source topic.
///
/// If the topic follows DFE naming convention (`{source}_land`), extracts
/// the source name. Otherwise returns `None`.
pub fn derive_dfe_source(source: &config::SourceConfig) -> Option<KafkaSource> {
    source
        .topics
        .first()
        .and_then(|topic| KafkaSource::source_from_topic(topic))
        .map(KafkaSource::new)
}

fn apply_sasl_tls(
    kafka_config: &mut KafkaConfig,
    sasl: &config::SaslConfig,
    tls: &config::TlsConfig,
) {
    if sasl.enabled {
        let mechanism = config::SaslMechanism::parse(&sasl.mechanism)
            .map_or(sasl.mechanism.as_str(), |known| known.as_librdkafka());
        kafka_config.sasl_mechanism = Some(mechanism.to_string());
        kafka_config.sasl_username = Some(sasl.username.clone());
        kafka_config.sasl_password = Some(sasl.password.clone());

        if tls.enabled {
            kafka_config.security_protocol = "sasl_ssl".to_string();
        } else {
            kafka_config.security_protocol = "sasl_plaintext".to_string();
        }
    } else if tls.enabled {
        kafka_config.security_protocol = "ssl".to_string();
    }

    if tls.enabled {
        kafka_config.tls.clone_from(&tls.client);
        // scalo's validate refuses this override in production.
        if tls.skip_verify {
            kafka_config.librdkafka_overrides.insert(
                CERTIFICATE_VERIFICATION_KEY.to_string(),
                "false".to_string(),
            );
        }
    }
}

/// librdkafka's broker certificate check, off when set to `false`.
const CERTIFICATE_VERIFICATION_KEY: &str = "enable.ssl.certificate.verification";

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::config::{SaslConfig, SinkConfig, SourceConfig, TlsConfig};
    use scalo::transport::kafka::KafkaTransport;

    fn default_source() -> SourceConfig {
        SourceConfig {
            brokers: vec!["broker-1:9092".into(), "broker-2:9092".into()],
            topics: vec!["input-topic".into()],
            group_id: "test-group".into(),
            ..SourceConfig::default()
        }
    }

    fn default_sink() -> SinkConfig {
        SinkConfig {
            brokers: vec!["broker-1:9092".into()],
            topic: "output-topic".into(),
            compression: "zstd".into(),
            ..SinkConfig::default()
        }
    }

    #[test]
    fn test_build_consumer_config_basic() {
        let source = default_source();
        let config = build_consumer_config(&source);
        assert_eq!(config.brokers, vec!["broker-1:9092", "broker-2:9092"]);
        assert_eq!(config.group, "test-group");
        assert_eq!(config.topics, vec!["input-topic"]);
        assert_eq!(config.client_id, "dfe-transform-vrl-consumer");
    }

    #[test]
    fn test_build_consumer_config_with_sasl() {
        let mut source = default_source();
        source.sasl = SaslConfig {
            enabled: true,
            mechanism: "scram_sha_512".into(),
            username: "user".into(),
            password: "pass".into(),
        };
        source.tls = TlsConfig {
            enabled: true,
            ..TlsConfig::default()
        };
        let config = build_consumer_config(&source);
        assert_eq!(config.sasl_mechanism, Some("SCRAM-SHA-512".into()));
        assert_eq!(config.sasl_username, Some("user".into()));
        assert_eq!(config.sasl_password, Some("pass".into()));
        assert_eq!(config.security_protocol, "sasl_ssl");
    }

    #[test]
    fn test_build_consumer_config_sasl_without_tls() {
        let mut source = default_source();
        source.sasl = SaslConfig {
            enabled: true,
            mechanism: "plain".into(),
            username: "u".into(),
            password: "p".into(),
        };
        let config = build_consumer_config(&source);
        assert_eq!(config.sasl_mechanism, Some("PLAIN".into()));
        assert_eq!(config.security_protocol, "sasl_plaintext");
    }

    #[test]
    fn test_build_consumer_config_tls_only() {
        let mut source = default_source();
        source.tls = TlsConfig {
            enabled: true,
            skip_verify: true,
            client: scalo::tls_config::ClientTlsConfig {
                trust: scalo::tls_config::TrustChoice::Bundle,
                ca_paths: vec!["/ca.pem".into()],
                client_cert_path: Some("/cert.pem".into()),
                client_key_path: Some("/key.pem".into()),
                ..Default::default()
            },
            ..TlsConfig::default()
        };
        let config = build_consumer_config(&source);
        assert_eq!(config.security_protocol, "ssl");
        assert_eq!(config.tls, source.tls.client);
        assert_eq!(
            config
                .librdkafka_overrides
                .get(CERTIFICATE_VERIFICATION_KEY)
                .map(String::as_str),
            Some("false")
        );

        // The producer sets its overrides wholesale, and skip_verify must survive that.
        let mut sink = default_sink();
        sink.tls = source.tls;
        let producer = build_producer_config(&sink, "p");
        assert_eq!(
            producer
                .librdkafka_overrides
                .get(CERTIFICATE_VERIFICATION_KEY)
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            producer
                .librdkafka_overrides
                .get("compression.type")
                .map(String::as_str),
            Some("zstd")
        );
    }

    /// The fetch settings the consumer runs with, and a client librdkafka builds from them.
    #[tokio::test]
    async fn the_consumer_fetches_in_small_blocks_unless_an_option_says_otherwise() {
        const KEYS: [&str; 4] = [
            "fetch.max.bytes",
            MESSAGE_MAX,
            "queued.max.messages.kbytes",
            "fetch.queue.backoff.ms",
        ];
        // `max_buffer_bytes`, the operator's options, and the value of each key.
        type Case = (
            u64,
            &'static [(&'static str, &'static str)],
            [&'static str; 4],
        );
        let default = SourceConfig::default().max_buffer_bytes;
        let cases: [Case; 11] = [
            (default, &[], ["1048576", "1048576", "16384", "50"]),
            (33_554_432, &[], ["1048576", "1048576", "32768", "50"]),
            (1023, &[], ["1048576", "1048576", "1", "50"]),
            (
                default,
                &[("fetch.max.bytes", "2097152")],
                ["2097152", "2097152", "16384", "50"],
            ),
            (
                default,
                &[("fetch.max.bytes", "262144")],
                ["262144", "262144", "16384", "50"],
            ),
            (
                default,
                &[("message.max.bytes", "8388608")],
                ["1048576", "1048576", "16384", "50"],
            ),
            (
                default,
                &[
                    ("fetch.max.bytes", "8388608"),
                    ("message.max.bytes", "4194304"),
                ],
                ["8388608", "8388608", "16384", "50"],
            ),
            (
                default,
                &[
                    ("fetch.max.bytes", "262144"),
                    ("message.max.bytes", "8388608"),
                ],
                ["262144", "262144", "16384", "50"],
            ),
            (
                default,
                &[("fetch.max.bytes", "0x40000")],
                ["0x40000", "0x40000", "16384", "50"],
            ),
            (
                default,
                &[("queued.max.messages.kbytes", "2048")],
                ["1048576", "1048576", "2048", "50"],
            ),
            (
                default,
                &[("fetch.queue.backoff.ms", "1000")],
                ["1048576", "1048576", "16384", "1000"],
            ),
        ];
        for (bytes, options, want) in cases {
            let mut source = default_source();
            source.brokers = vec!["127.0.0.1:1".into()];
            source.max_buffer_bytes = bytes;
            source.librdkafka_options = options
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            let config = build_consumer_config(&source);
            let mut runs = config.sizing.resolved_consumer_map();
            runs.extend(config.librdkafka_overrides.clone());
            let runs = KEYS.map(|key| runs.get(key).map_or("", String::as_str));
            assert_eq!(runs, want, "{bytes} {options:?}");
            let built = KafkaTransport::receiver(&config).await;
            assert!(built.is_ok(), "{options:?}: {:?}", built.err());
        }
    }

    /// The interval always reaches librdkafka, because scalo sets 5000 when
    /// none is given, and 0 is how statistics are turned off.
    #[test]
    fn statistics_interval_reaches_librdkafka_including_zero() {
        for interval in [0_u32, 1000, 5000] {
            let mut source = default_source();
            source.statistics_interval_ms = interval;
            let config = build_consumer_config(&source);
            assert_eq!(
                config
                    .librdkafka_overrides
                    .get("statistics.interval.ms")
                    .map(String::as_str),
                Some(interval.to_string().as_str()),
            );
        }
    }

    /// `/readyz` reads scalo's health registry, so each Kafka transport this
    /// service builds must register there: a refused credential, a missing
    /// topic or a fenced consumer then takes the pod out of service.
    #[tokio::test]
    async fn the_kafka_transports_register_with_readiness() {
        let count = || {
            scalo::health::HealthRegistry::components()
                .iter()
                .filter(|(name, _)| name == "transport:kafka")
                .count()
        };
        let mut source = default_source();
        source.brokers = vec!["127.0.0.1:1".into()];
        let consumer = KafkaTransport::receiver(&build_consumer_config(&source))
            .await
            .unwrap();
        let mut sink = default_sink();
        sink.brokers = vec!["127.0.0.1:1".into()];
        let producer = KafkaTransport::sender(&build_producer_config(&sink, "p"))
            .await
            .unwrap();
        // At least, not exactly: a test in the same process may hold its own.
        assert!(count() >= 2, "{} transport:kafka checks", count());
        drop((consumer, producer));
    }

    /// Production refuses a plaintext consumer or producer unless its side's
    /// `allow_insecure_transport` opts in, and SASL PLAIN over plaintext stays
    /// refused in every environment, with or without it.
    #[test]
    fn production_starts_plaintext_kafka_only_with_the_opt_in() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for allow_insecure_transport in [false, true] {
            let mut source = default_source();
            source.brokers = vec!["127.0.0.1:1".into()];
            source.allow_insecure_transport = allow_insecure_transport;
            let mut sink = default_sink();
            sink.brokers = vec!["127.0.0.1:1".into()];
            sink.allow_insecure_transport = allow_insecure_transport;

            let (consumer, producer) = temp_env::with_vars(
                [
                    ("APP_ENV", Some("production")),
                    ("ENVIRONMENT", None),
                    ("ENV", None),
                ],
                || {
                    runtime.block_on(async {
                        (
                            KafkaTransport::receiver(&build_consumer_config(&source)).await,
                            KafkaTransport::sender(&build_producer_config(&sink, "p")).await,
                        )
                    })
                },
            );
            for (side, built) in [("consumer", consumer), ("producer", producer)] {
                match built {
                    Ok(transport) => {
                        assert!(
                            allow_insecure_transport,
                            "{side}: production built plaintext"
                        );
                        drop(transport);
                    }
                    Err(e) => {
                        assert!(
                            !allow_insecure_transport,
                            "{side}: the opt-in did not start: {e}"
                        );
                        assert!(
                            e.to_string().contains("allow_insecure_transport"),
                            "{side}: {e}"
                        );
                    }
                }
            }

            let plain = SaslConfig {
                enabled: true,
                mechanism: "plain".into(),
                username: "u".into(),
                password: "p".into(),
            };
            source.sasl = plain.clone();
            sink.sasl = plain;
            for production in [false, true] {
                for refused in [
                    build_consumer_config(&source).validate(production),
                    build_producer_config(&sink, "p").validate(production),
                ] {
                    let refusal = refused.expect_err("PLAIN over sasl_plaintext");
                    assert!(refusal.contains("SASL PLAIN requires"), "{refusal}");
                }
            }
        }
    }

    #[test]
    fn test_build_consumer_config_librdkafka_overrides() {
        let mut source = default_source();
        source
            .librdkafka_options
            .insert("fetch.min.bytes".into(), "1024".into());
        let config = build_consumer_config(&source);
        assert_eq!(
            config.librdkafka_overrides.get("fetch.min.bytes"),
            Some(&"1024".to_string())
        );
    }

    /// A private broker CA travels as PEM text, so a pod with no certificate
    /// file mounted still verifies the broker, and production posture accepts it.
    #[test]
    fn a_private_ca_reaches_librdkafka_as_pem_without_a_mounted_file() {
        const PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBprivateca\n-----END CERTIFICATE-----\n";
        let sasl = SaslConfig {
            enabled: true,
            mechanism: "scram_sha_512".into(),
            username: "u".into(),
            password: "p".into(),
        };
        let tls = TlsConfig {
            enabled: true,
            ..TlsConfig::default()
        };

        let mut source = default_source();
        source.sasl = sasl.clone();
        source.tls = tls.clone();
        source
            .librdkafka_options
            .insert("ssl.ca.pem".into(), PEM.into());
        let consumer = build_consumer_config(&source);
        assert_eq!(consumer.security_protocol, "sasl_ssl");
        assert_eq!(consumer.tls.ca_paths, Vec::<std::path::PathBuf>::new());
        assert_eq!(
            consumer
                .librdkafka_overrides
                .get("ssl.ca.pem")
                .map(String::as_str),
            Some(PEM)
        );
        consumer.validate(true).unwrap();

        let mut sink = default_sink();
        sink.sasl = sasl;
        sink.tls = tls;
        sink.librdkafka_options
            .insert("ssl.ca.pem".into(), PEM.into());
        let producer = build_producer_config(&sink, "p");
        producer.validate(true).unwrap();
        // scalo refuses a Kafka TLS client without the OpenSSL floor file the image names.
        let floor = tempfile::tempdir().unwrap();
        let client = temp_env::with_var(
            "OPENSSL_CONF",
            Some(floor.path().join("openssl.cnf")),
            || scalo::transport::kafka::producer_client_config(&producer, &[]),
        )
        .unwrap();
        assert_eq!(client.get("ssl.ca.pem"), Some(PEM));
        assert_eq!(client.get("security.protocol"), Some("sasl_ssl"));
    }

    #[test]
    fn test_build_producer_config_basic() {
        let sink = default_sink();
        let config = build_producer_config(&sink, "test-pipeline");
        assert_eq!(config.brokers, vec!["broker-1:9092"]);
        assert_eq!(config.topics, vec!["output-topic"]);
        assert_eq!(config.client_id, "dfe-transform-vrl-producer-test-pipeline");
        assert_eq!(config.group, "");
    }

    #[test]
    fn test_build_producer_config_overrides() {
        let sink = default_sink();
        let config = build_producer_config(&sink, "p");
        assert_eq!(
            config.librdkafka_overrides.get("compression.type"),
            Some(&"zstd".to_string())
        );
        assert_eq!(
            config.librdkafka_overrides.get("message.timeout.ms"),
            Some(&sink.message_timeout_ms.to_string())
        );
    }

    #[test]
    fn a_librdkafka_option_replaces_ours_under_either_name() {
        for (key, value, ours) in [
            ("linger.ms", "5", None),
            ("compression.codec", "lz4", Some("compression.type")),
            ("delivery.timeout.ms", "60000", Some("message.timeout.ms")),
        ] {
            let mut sink = default_sink();
            sink.librdkafka_options.insert(key.into(), value.into());
            let overrides = build_producer_config(&sink, "p").librdkafka_overrides;
            assert_eq!(overrides.get(key).map(String::as_str), Some(value));
            if let Some(ours) = ours {
                assert_eq!(overrides.get(ours), None, "{key} and {ours} both set");
            }
        }
    }

    #[test]
    fn test_derive_dfe_source_from_land_topic() {
        let source = SourceConfig {
            topics: vec!["syslog_land".into()],
            ..SourceConfig::default()
        };
        let dfe = derive_dfe_source(&source).unwrap();
        assert_eq!(dfe.name(), "syslog");
        assert_eq!(dfe.input_topic(), "syslog_land");
        assert_eq!(dfe.output_topic(), "syslog_load");
    }

    #[test]
    fn test_derive_dfe_source_no_convention() {
        let source = SourceConfig {
            topics: vec!["custom-topic".into()],
            ..SourceConfig::default()
        };
        assert!(derive_dfe_source(&source).is_none());
    }

    #[test]
    fn test_sasl_mechanism_mapping() {
        let mut source = default_source();
        source.sasl.enabled = true;

        source.sasl.mechanism = "scram_sha_256".into();
        let config = build_consumer_config(&source);
        assert_eq!(config.sasl_mechanism, Some("SCRAM-SHA-256".into()));

        source.sasl.mechanism = "scram_sha_512".into();
        let config = build_consumer_config(&source);
        assert_eq!(config.sasl_mechanism, Some("SCRAM-SHA-512".into()));

        source.sasl.mechanism = "plain".into();
        let config = build_consumer_config(&source);
        assert_eq!(config.sasl_mechanism, Some("PLAIN".into()));
    }

    /// The Kafka Secret's spelling reaches librdkafka as librdkafka's own name.
    #[test]
    fn librdkafka_mechanism_spellings_reach_the_client_unchanged() {
        for (given, sent) in [
            ("PLAIN", "PLAIN"),
            ("SCRAM-SHA-256", "SCRAM-SHA-256"),
            ("SCRAM-SHA-512", "SCRAM-SHA-512"),
            ("scram-sha-512", "SCRAM-SHA-512"),
        ] {
            let mut source = default_source();
            source.sasl.enabled = true;
            source.sasl.mechanism = given.into();
            assert_eq!(
                build_consumer_config(&source).sasl_mechanism.as_deref(),
                Some(sent),
                "consumer, {given}"
            );

            let mut sink = default_sink();
            sink.sasl.enabled = true;
            sink.sasl.mechanism = given.into();
            assert_eq!(
                build_producer_config(&sink, "p").sasl_mechanism.as_deref(),
                Some(sent),
                "producer, {given}"
            );
        }
    }
}
