// Project:   dfe-transform-vrl
// File:      tests/e2e/connectivity.rs
// Purpose:   Smoke test live Kafka connectivity (creds + SASL handshake)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Quick smoke test that verifies the live Kafka credentials in `.env`
//! actually work. Helpful for catching stale creds before running long
//! pipeline tests.

use std::time::Duration;

use scalo::transport::kafka::{KafkaConfig, KafkaProfile, KafkaTransport};
use scalo::transport::{SendResult, TransportBase, TransportSender};

use super::common;

#[tokio::test]
#[ignore = "requires live Kafka broker (KAFKA_BROKERS env). \
    Run explicitly with `cargo nextest run -- --ignored`. \
    The broker it reaches can be one somebody else owns."]
async fn test_live_kafka_connectivity_smoke() {
    let Some(kf) = common::named_kafka() else {
        eprintln!("SKIP: no live Kafka is named");
        return;
    };
    eprintln!("Live Kafka TCP OK at {}", kf.brokers);

    let topic = common::test_topic("conn-smoke");
    let mut config = KafkaConfig {
        profile: KafkaProfile::DevTest,
        brokers: kf.brokers.split(',').map(String::from).collect(),
        group: format!("dfe-conn-smoke-{topic}"),
        client_id: "dfe-transform-vrl-conn-smoke".to_string(),
        topics: vec![topic.clone()],
        ..KafkaConfig::devtest()
    };
    config.security_protocol = kf.security_protocol.clone();
    if kf.has_sasl() {
        config.sasl_mechanism = kf.sasl_mechanism.clone();
        config.sasl_username = kf.sasl_user.clone();
        config.sasl_password = kf.sasl_password.clone().map(scalo::SensitiveString::from);
    }

    let result = tokio::time::timeout(Duration::from_secs(20), KafkaTransport::new(&config)).await;
    match result {
        Ok(Ok(transport)) => {
            eprintln!("KafkaTransport::new OK");
            // Send with timeout to detect hangs early
            let send_result = tokio::time::timeout(
                Duration::from_secs(15),
                transport.send(&topic, bytes::Bytes::from_static(b"hello")),
            )
            .await;
            match send_result {
                Ok(SendResult::Ok) => eprintln!("Send OK"),
                Ok(refused) => panic!("Send failed: {refused:?}"),
                Err(e) => panic!("Send TIMED OUT after 15s: {e}"),
            }
            let _ = tokio::time::timeout(Duration::from_secs(5), transport.close()).await;
            eprintln!("Close OK");
        }
        Ok(Err(e)) => {
            panic!("KafkaTransport::new failed (probably bad creds): {e}");
        }
        Err(e) => {
            panic!(
                "KafkaTransport::new TIMED OUT after 20s -- likely SASL/TLS handshake hung: {e}"
            );
        }
    }
}

/// A named cluster is the one broker a test uses.
#[tokio::test]
#[should_panic(expected = "does not answer")]
async fn a_named_broker_is_never_swapped_for_a_container() {
    temp_env::async_with_vars(
        [
            ("TEST_MODE", Some("remote")),
            ("KAFKA_BROKERS", Some("127.0.0.1:1")),
        ],
        async {
            let _ = common::KafkaTestEnv::ensure("named").await;
        },
    )
    .await;
}
