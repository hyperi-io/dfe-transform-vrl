// Project:   dfe-transform-vrl
// File:      tests/e2e/kafka_tls.rs
// Purpose:   The source and sink Kafka clients over SASL_SSL, trusting the CA SSL_CERT_FILE names
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The consumer and producer this service builds from its own `source` and
//! `sink` config, against a real broker with a private CA and SCRAM-SHA-512.
//!
//! The config names no CA file, as the chart deploys it: the CA arrives in the
//! bundle `SSL_CERT_FILE` names. A bundle holding another CA must be refused.
//! The broker is one this test holds alone, from scalo's `TlsBroker`.

use std::time::{Duration, Instant};

use bytes::Bytes;
use dfe_transform_vrl::config::{SaslConfig, SinkConfig, SourceConfig, TlsConfig};
use dfe_transform_vrl::kafka::{build_consumer_config, build_producer_config};
use scalo::transport::kafka::test_support::{
    SCRAM_USER, TlsBroker, require_docker, scram_password, skip_or_fail,
};
use scalo::transport::kafka::{KafkaAdmin, KafkaTransport};
use scalo::transport::{SendResult, TransportBase, TransportReceiver, TransportSender};

use crate::common::SUITE;

/// Group join plus the first fetch, on a single-node broker busy with a JVM start.
const ROUND_TRIP_WITHIN: Duration = Duration::from_secs(90);

/// Retries of a `Backpressured` send, each bounded by the sink's message timeout.
const SEND_WITHIN: Duration = Duration::from_secs(60);

/// How long a consumer that trusts the wrong CA is watched for a record.
const REFUSED_WITHIN: Duration = Duration::from_secs(20);

/// The endpoints as a deployment's config writes them, with no CA file named.
fn endpoints(broker: &TlsBroker, topic: &str) -> (SourceConfig, SinkConfig) {
    let sasl = SaslConfig {
        enabled: true,
        mechanism: "scram_sha_512".into(),
        username: SCRAM_USER.into(),
        password: scram_password().into(),
    };
    let tls = TlsConfig {
        enabled: true,
        ..TlsConfig::default()
    };
    let source = SourceConfig {
        brokers: vec![broker.sasl_ssl.clone()],
        topics: vec![topic.to_string()],
        group_id: format!("group-{topic}"),
        auto_offset_reset: "earliest".into(),
        sasl: sasl.clone(),
        tls: tls.clone(),
        ..SourceConfig::default()
    };
    let sink = SinkConfig {
        brokers: vec![broker.sasl_ssl.clone()],
        topic: topic.to_string(),
        message_timeout_ms: 8_000,
        sasl,
        tls,
        ..SinkConfig::default()
    };
    (source, sink)
}

/// Create `topic`, send one record through the sink and read it back through
/// the source.
async fn round_trip(broker: &TlsBroker, topic: &str) -> Result<(), String> {
    let (source, sink) = endpoints(broker, topic);
    let producer_config = build_producer_config(&sink, "tls");
    KafkaAdmin::new(&producer_config)
        .map_err(|e| format!("admin client: {e}"))?
        .create_topics(&[(topic, 1, 1)])
        .await
        .map_err(|e| format!("create topic: {e}"))?;

    let producer = KafkaTransport::sender(&producer_config)
        .await
        .map_err(|e| format!("producer: {e}"))?;
    let payload = format!("{{\"topic\":\"{topic}\"}}");
    // A new topic's leader can lag create_topics, and scalo answers that `Backpressured`.
    let send_by = Instant::now() + SEND_WITHIN;
    loop {
        match producer.send(topic, Bytes::from(payload.clone())).await {
            SendResult::Ok => break,
            SendResult::Backpressured if Instant::now() < send_by => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            sent => return Err(format!("send was not confirmed: {sent:?}")),
        }
    }

    let consumer = KafkaTransport::receiver(&build_consumer_config(&source))
        .await
        .map_err(|e| format!("consumer: {e}"))?;
    let deadline = Instant::now() + ROUND_TRIP_WITHIN;
    while Instant::now() < deadline {
        let batch = consumer.recv(10).await.map_err(|e| format!("recv: {e}"))?;
        if batch
            .records
            .iter()
            .any(|record| record.payload.as_ref() == payload.as_bytes())
        {
            let _ = consumer.close().await;
            let _ = producer.close().await;
            return Ok(());
        }
    }
    Err(format!(
        "record never came back within {ROUND_TRIP_WITHIN:?}"
    ))
}

/// Under a CA that did not sign the broker, neither the producer nor the
/// consumer this service builds can use `topic`, which holds a record.
async fn refused(broker: &TlsBroker, topic: &str) -> Result<(), String> {
    let (source, sink) = endpoints(broker, topic);
    if let Ok(producer) = KafkaTransport::sender(&build_producer_config(&sink, "tls")).await {
        let sent = producer.send(topic, Bytes::from_static(b"{}")).await;
        let _ = producer.close().await;
        if matches!(sent, SendResult::Ok) {
            return Err("the producer delivered".to_string());
        }
    }
    let Ok(consumer) = KafkaTransport::receiver(&build_consumer_config(&source)).await else {
        return Ok(());
    };
    let deadline = Instant::now() + REFUSED_WITHIN;
    while Instant::now() < deadline {
        match consumer.recv(10).await {
            Ok(batch) if !batch.records.is_empty() => {
                return Err("the consumer read a record".to_string());
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    let _ = consumer.close().await;
    Ok(())
}

/// Run `test` with the bundle at `path` as the trust store, on a runtime built
/// after the variables are set and gone before they are restored.
fn under_bundle<T>(path: &str, floor: &str, test: impl Future<Output = T>) -> T {
    temp_env::with_vars(
        [
            ("SSL_CERT_FILE", Some(path)),
            ("SSL_CERT_DIR", None),
            ("OPENSSL_CONF", Some(floor)),
        ],
        || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(test)
        },
    )
}

#[test]
fn the_kafka_clients_trust_the_ca_ssl_cert_file_names() {
    if !require_docker() {
        return;
    }
    // One thread, so no other reads the environment while it changes.
    let starter = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let broker = match starter.block_on(TlsBroker::start(&SUITE, "kafka-tls-ssl-cert-file")) {
        Ok(broker) => broker,
        Err(e) => {
            skip_or_fail(&format!("the TLS broker would not start ({e})"));
            return;
        }
    };

    // scalo refuses a Kafka TLS client without the OpenSSL floor file the image names.
    let floor_dir = tempfile::tempdir().expect("floor dir");
    let floor = floor_dir
        .path()
        .join("openssl.cnf")
        .to_string_lossy()
        .into_owned();
    let topic = "vrl-tls";
    under_bundle(
        &broker.pki.file("ca.crt"),
        &floor,
        round_trip(&broker, topic),
    )
    .expect("the CA that signed the broker is trusted");
    under_bundle(
        &broker.pki.file("rogue-ca.crt"),
        &floor,
        refused(&broker, topic),
    )
    .expect("a bundle holding another CA is refused");
}
