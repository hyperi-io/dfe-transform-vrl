// Project:   dfe-transform-vrl
// File:      src/enrichment/stix.rs
// Purpose:   STIX 2.1 indicator parsing and materialisation into `FxHashMap`
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Parse STIX 2.1 bundles from a file and materialise indicators into
//! `FxHashMap<CompactKey, Arc<ObjectMap>>` for O(1) enrichment lookups.
//!
//! The bundle is a mounted file. Nothing here fetches a TAXII feed. No
//! dedicated STIX crate -- STIX 2.1 is JSON with a known schema, parsed via
//! `serde_json`.

use std::sync::Arc;

use scalo::grippo::ip::IpNetwork;
use serde::Deserialize;
use vrl::value::{KeyString, ObjectMap, Value};

use crate::enrichment::loader::LoadedTable;
use crate::enrichment::rows::Networks;
use crate::enrichment::table::{CompactKey, RowMap};

/// The column that holds an indicator's value, which an address lookup pins
/// to find the CIDR indicators that hold the address.
pub const INDICATOR_COLUMN: &str = "indicator";

// ---------------------------------------------------------------------------
// STIX 2.1 model (minimal -- just what we need for indicator extraction)
// ---------------------------------------------------------------------------

/// STIX 2.1 bundle envelope.
#[derive(Debug, Deserialize)]
struct StixBundle {
    #[serde(default)]
    objects: Vec<StixObject>,
}

/// STIX 2.1 object (we only extract indicators).
#[derive(Debug, Deserialize)]
struct StixObject {
    #[serde(rename = "type")]
    object_type: String,
    #[serde(default)]
    pattern: Option<String>,
    #[serde(default)]
    confidence: Option<u32>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    created: Option<String>,
    #[serde(default)]
    valid_from: Option<String>,
    #[serde(default)]
    valid_until: Option<String>,
    #[serde(default)]
    labels: Option<Vec<String>>,
    #[serde(default)]
    object_marking_refs: Option<Vec<String>>,
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Load a STIX 2.1 bundle file and materialise its indicators, keyed by
/// indicator value (IP, domain, hash, etc.).
///
/// # Errors
///
/// Returns an error when the file cannot be read, or the bundle is not valid STIX 2.1 JSON.
pub fn load_stix(
    path: &str,
    table_name: &str,
    key_columns: &[String],
) -> crate::Result<LoadedTable> {
    let json_bytes = std::fs::read(path).map_err(|e| {
        crate::Error::Enrichment(format!("table '{table_name}': read STIX file {path}: {e}"))
    })?;
    materialise_stix(&json_bytes, table_name, key_columns)
}

/// Parse STIX 2.1 JSON and materialise indicators into an `FxHashMap`.
///
/// Extracts indicator objects, parses their STIX patterns to get the
/// indicator value (IP, domain, hash), and builds a lookup table.
///
/// # Errors
///
/// Returns an error when `json_bytes` is not valid STIX 2.1 JSON.
pub fn materialise_stix(
    json_bytes: &[u8],
    table_name: &str,
    key_columns: &[String],
) -> crate::Result<LoadedTable> {
    let bundle: StixBundle = serde_json::from_slice(json_bytes).map_err(|e| {
        crate::Error::Enrichment(format!("table '{table_name}': invalid STIX JSON: {e}"))
    })?;

    let mut rows = RowMap::default();
    let mut columns: Vec<KeyString> = Vec::new();
    let mut networks: Vec<(IpNetwork, Arc<ObjectMap>)> = Vec::new();
    let mut unsupported: usize = 0;

    for obj in &bundle.objects {
        if obj.object_type != "indicator" {
            continue;
        }

        let Some(ref pattern) = obj.pattern else {
            continue;
        };

        let Some(comparison) = parse_pattern(pattern) else {
            unsupported += 1;
            continue;
        };

        let network = cidr_network(comparison.path, &comparison.value);
        let mut row = ObjectMap::new();
        row.insert(
            KeyString::from("indicator_type"),
            Value::from(indicator_type(comparison.path)),
        );
        row.insert(
            KeyString::from(INDICATOR_COLUMN),
            Value::from(comparison.value),
        );

        if let Some(ref name) = obj.name {
            row.insert(KeyString::from("name"), Value::from(name.as_str()));
        }
        if let Some(ref desc) = obj.description {
            row.insert(KeyString::from("description"), Value::from(desc.as_str()));
        }
        if let Some(confidence) = obj.confidence {
            row.insert(
                KeyString::from("confidence"),
                Value::Integer(i64::from(confidence)),
            );
        }
        if let Some(ref id) = obj.id {
            row.insert(KeyString::from("stix_id"), Value::from(id.as_str()));
        }
        if let Some(ref created) = obj.created {
            row.insert(KeyString::from("created"), Value::from(created.as_str()));
        }
        if let Some(ref valid_from) = obj.valid_from {
            row.insert(
                KeyString::from("valid_from"),
                Value::from(valid_from.as_str()),
            );
        }
        if let Some(ref valid_until) = obj.valid_until {
            row.insert(
                KeyString::from("valid_until"),
                Value::from(valid_until.as_str()),
            );
        }
        if let Some(ref labels) = obj.labels {
            let label_values: Vec<Value> = labels.iter().map(|l| Value::from(l.as_str())).collect();
            row.insert(KeyString::from("labels"), Value::Array(label_values));
        }

        // Extract TLP from marking refs (simplified -- looks for TLP marking IDs)
        if let Some(ref markings) = obj.object_marking_refs
            && let Some(tlp) = extract_tlp_from_markings(markings)
        {
            row.insert(KeyString::from("tlp"), Value::from(tlp));
        }

        crate::enrichment::loader::union_columns(&mut columns, &row);

        let key = CompactKey::from_row(&row, key_columns);
        let row = Arc::new(row);
        if let Some(network) = network {
            networks.push((network, Arc::clone(&row)));
        }
        rows.entry(key).or_default().push(row);
    }

    if unsupported > 0 {
        tracing::warn!(
            table = table_name,
            indicators = unsupported,
            "STIX indicators skipped: only a single [<object path> = '<value>'] pattern is supported"
        );
    }

    Ok(LoadedTable {
        rows,
        columns,
        networks: Networks::new(INDICATOR_COLUMN, networks),
    })
}

/// The network an IPv4 or IPv6 indicator names when its value is in CIDR
/// notation, such as `10.0.0.0/8`. A bare address is an exact-text row.
fn cidr_network(path: &str, value: &str) -> Option<IpNetwork> {
    matches!(indicator_type(path), "ipv4" | "ipv6")
        .then(|| IpNetwork::parse(value.as_bytes()).ok())
        .flatten()
}

// ---------------------------------------------------------------------------
// STIX pattern parsing
// ---------------------------------------------------------------------------

/// The one comparison a supported STIX pattern makes.
struct Comparison<'a> {
    /// Object path left of the operator, e.g. `ipv4-addr:value`.
    path: &'a str,
    /// The quoted value, unescaped.
    value: String,
}

/// Read a pattern that is exactly one `[<object path> = '<value>']`.
///
/// Every other shape is refused rather than reduced to its first value: `AND`,
/// `OR`, a second observation, `!=`, `LIKE`, `IN`, `MATCHES` and qualifiers
/// such as `WITHIN` all change what the pattern matches. Inside the value,
/// `\'` and `\\` are the escapes STIX defines.
fn parse_pattern(pattern: &str) -> Option<Comparison<'_>> {
    let body = pattern
        .trim()
        .strip_prefix('[')?
        .strip_suffix(']')?
        .trim_start();
    let path_end = object_path_end(body)?;
    let (path, rest) = body.split_at(path_end);
    let rest = rest.trim_start().strip_prefix('=')?.trim_start();
    let quoted = rest.strip_prefix('\'')?;

    let mut value = String::new();
    let mut chars = quoted.char_indices();
    let close = loop {
        match chars.next()? {
            (_, '\\') => value.push(chars.next()?.1),
            (at, '\'') => break at,
            (_, c) => value.push(c),
        }
    };
    let trailing = &quoted[close + 1..];
    (!value.is_empty() && trailing.trim().is_empty()).then_some(Comparison { path, value })
}

/// Byte length of the object path at the start of `body`: up to the first
/// space or operator character outside a quoted step such as `'SHA-256'`.
fn object_path_end(body: &str) -> Option<usize> {
    let mut quoted = false;
    for (at, c) in body.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            c if !quoted && (c.is_whitespace() || matches!(c, '=' | '!' | '<' | '>')) => {
                return (at > 0).then_some(at);
            }
            _ => {}
        }
    }
    None
}

/// The indicator type, from the object path a pattern compares: `ipv4-addr`,
/// `ipv6-addr`, `domain-name`, `file:hashes.*`, `url` and `email-addr`.
fn indicator_type(path: &str) -> &'static str {
    let (object, property) = path.split_once(':').unwrap_or((path, ""));
    match object {
        "ipv4-addr" => "ipv4",
        "ipv6-addr" => "ipv6",
        "domain-name" => "domain",
        "file" if property.starts_with("hashes") => "hash",
        "url" => "url",
        "email-addr" => "email",
        _ => "unknown",
    }
}

/// The marking definitions STIX 2.1 defines for TLP, by their full id.
const TLP_MARKINGS: [(&str, &str); 4] = [
    (
        "marking-definition--613f2e26-407d-48c7-9eca-b8e91df99dc9",
        "white",
    ),
    (
        "marking-definition--34098fce-860f-48ae-8e50-ebd3cc5e41da",
        "green",
    ),
    (
        "marking-definition--f88d31f6-486f-44da-b317-01333bde0b82",
        "amber",
    ),
    (
        "marking-definition--5e57c739-391a-4eb3-b6be-7d15ca92d5ed",
        "red",
    ),
];

/// Extract the TLP level from STIX marking definition references: the first
/// reference that is one of the four TLP marking definition ids.
fn extract_tlp_from_markings(markings: &[String]) -> Option<&'static str> {
    markings.iter().find_map(|marking| {
        TLP_MARKINGS
            .iter()
            .find(|(id, _)| marking == id)
            .map(|(_, level)| *level)
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn extract_indicator_from_pattern(pattern: &str) -> Option<String> {
        parse_pattern(pattern).map(|comparison| comparison.value)
    }

    fn indicator_type_from_pattern(pattern: &str) -> &'static str {
        parse_pattern(pattern).map_or("unknown", |comparison| indicator_type(comparison.path))
    }

    /// The single row materialised for `indicator`.
    fn indicator_row(rows: &RowMap, indicator: &str) -> Arc<ObjectMap> {
        let mut probe = ObjectMap::new();
        probe.insert("indicator".into(), Value::from(indicator));
        let key = CompactKey::from_row(&probe, &["indicator".to_string()]);
        let bucket = rows.get(&key).unwrap();
        assert_eq!(bucket.len(), 1);
        Arc::clone(&bucket[0])
    }

    fn sample_stix_bundle() -> &'static str {
        r#"{
            "type": "bundle",
            "id": "bundle--test-001",
            "objects": [
                {
                    "type": "indicator",
                    "id": "indicator--001",
                    "pattern": "[ipv4-addr:value = '203.0.113.50']",
                    "confidence": 85,
                    "name": "Malicious IP",
                    "description": "Known C2 server",
                    "created": "2026-01-01T00:00:00Z",
                    "valid_from": "2026-01-01T00:00:00Z",
                    "labels": ["malicious-activity"],
                    "object_marking_refs": ["marking-definition--f88d31f6-486f-44da-b317-01333bde0b82"]
                },
                {
                    "type": "indicator",
                    "id": "indicator--002",
                    "pattern": "[domain-name:value = 'evil.example.com']",
                    "confidence": 70,
                    "name": "Phishing domain"
                },
                {
                    "type": "indicator",
                    "id": "indicator--003",
                    "pattern": "[file:hashes.'SHA-256' = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855']",
                    "confidence": 95,
                    "name": "Known malware hash"
                },
                {
                    "type": "malware",
                    "id": "malware--001",
                    "name": "BadBot"
                }
            ]
        }"#
    }

    #[test]
    fn materialise_stix_extracts_indicators() {
        let rows = materialise_stix(
            sample_stix_bundle().as_bytes(),
            "threats",
            &["indicator".into()],
        )
        .unwrap()
        .rows;

        // 3 indicators (malware object is skipped)
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn materialise_stix_ip_lookup() {
        let rows = materialise_stix(
            sample_stix_bundle().as_bytes(),
            "threats",
            &["indicator".into()],
        )
        .unwrap()
        .rows;

        let row = indicator_row(&rows, "203.0.113.50");

        assert_eq!(row.get("name"), Some(&Value::from("Malicious IP")));
        assert_eq!(row.get("confidence"), Some(&Value::Integer(85)));
        assert_eq!(row.get("indicator_type"), Some(&Value::from("ipv4")));
        assert_eq!(row.get("tlp"), Some(&Value::from("amber")));
    }

    #[test]
    fn materialise_stix_domain_lookup() {
        let rows = materialise_stix(
            sample_stix_bundle().as_bytes(),
            "threats",
            &["indicator".into()],
        )
        .unwrap()
        .rows;

        let row = indicator_row(&rows, "evil.example.com");

        assert_eq!(row.get("indicator_type"), Some(&Value::from("domain")));
    }

    #[test]
    fn materialise_stix_hash_lookup() {
        let rows = materialise_stix(
            sample_stix_bundle().as_bytes(),
            "threats",
            &["indicator".into()],
        )
        .unwrap()
        .rows;

        let hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let row = indicator_row(&rows, hash);

        assert_eq!(row.get("indicator_type"), Some(&Value::from("hash")));
        assert_eq!(row.get("confidence"), Some(&Value::Integer(95)));
    }

    #[test]
    fn materialise_stix_invalid_json() {
        assert!(materialise_stix(b"not json", "t", &["indicator".into()]).is_err());
    }

    #[test]
    fn materialise_stix_empty_bundle() {
        let bundle = r#"{"type": "bundle", "objects": []}"#;
        let rows = materialise_stix(bundle.as_bytes(), "t", &["indicator".into()])
            .unwrap()
            .rows;
        assert!(rows.is_empty());
    }

    #[test]
    fn materialise_stix_no_indicators() {
        let bundle = r#"{"type": "bundle", "objects": [{"type": "malware", "name": "x"}]}"#;
        let rows = materialise_stix(bundle.as_bytes(), "t", &["indicator".into()])
            .unwrap()
            .rows;
        assert!(rows.is_empty());
    }

    #[test]
    fn materialise_stix_indicator_without_pattern_skipped() {
        let bundle =
            r#"{"type": "bundle", "objects": [{"type": "indicator", "name": "no pattern"}]}"#;
        let rows = materialise_stix(bundle.as_bytes(), "t", &["indicator".into()])
            .unwrap()
            .rows;
        assert!(rows.is_empty());
    }

    #[test]
    fn extract_indicator_ipv4() {
        let pattern = "[ipv4-addr:value = '1.2.3.4']";
        assert_eq!(
            extract_indicator_from_pattern(pattern),
            Some("1.2.3.4".into())
        );
    }

    #[test]
    fn extract_indicator_domain() {
        let pattern = "[domain-name:value = 'evil.com']";
        assert_eq!(
            extract_indicator_from_pattern(pattern),
            Some("evil.com".into())
        );
    }

    #[test]
    fn extract_indicator_no_quotes() {
        let pattern = "[ipv4-addr:value = ]";
        assert!(extract_indicator_from_pattern(pattern).is_none());
    }

    #[test]
    fn extract_indicator_empty_value() {
        let pattern = "[ipv4-addr:value = '']";
        assert!(extract_indicator_from_pattern(pattern).is_none());
    }

    /// Only a single `=` comparison on one observation is an indicator value.
    /// Anything else would be weakened to its first quoted value, so it is refused.
    #[test]
    fn a_pattern_is_read_only_when_it_is_one_equality() {
        for (pattern, want) in [
            ("[ipv4-addr:value = '1.2.3.4']", Some("1.2.3.4")),
            ("[ipv4-addr:value='1.2.3.4']", Some("1.2.3.4")),
            (
                "  [ domain-name:value = 'evil.example.com' ]  ",
                Some("evil.example.com"),
            ),
            ("[file:hashes.'SHA-256' = 'abc123']", Some("abc123")),
            ("[file:name = 'it\\'s.exe']", Some("it's.exe")),
            ("[url:value = 'http://x/a\\\\b']", Some("http://x/a\\b")),
            ("[ipv4-addr:value != '1.2.3.4']", None),
            (
                "[ipv4-addr:value = '1.2.3.4' AND ipv4-addr:value = '5.6.7.8']",
                None,
            ),
            (
                "[ipv4-addr:value = '1.2.3.4' OR ipv4-addr:value = '5.6.7.8']",
                None,
            ),
            (
                "[ipv4-addr:value = '1.2.3.4'] OR [ipv4-addr:value = '5.6.7.8']",
                None,
            ),
            ("[ipv4-addr:value = '1.2.3.4'] WITHIN 300 SECONDS", None),
            ("[domain-name:value LIKE 'evil%']", None),
            ("[ipv4-addr:value IN ('1.2.3.4', '5.6.7.8')]", None),
            ("[ipv4-addr:value = '1.2.3.4]", None),
            ("ipv4-addr:value = '1.2.3.4'", None),
            ("[ipv4-addr:value = '']", None),
        ] {
            assert_eq!(
                extract_indicator_from_pattern(pattern).as_deref(),
                want,
                "{pattern}"
            );
        }
    }

    /// The type comes from the object the pattern compares, not from text
    /// anywhere in it.
    #[test]
    fn the_indicator_type_is_the_compared_object() {
        assert_eq!(
            indicator_type_from_pattern("[url:value = 'http://ipv4-addr.example/']"),
            "url"
        );
    }

    /// A refused pattern costs only its own indicator, never the bundle.
    #[test]
    fn a_compound_indicator_is_skipped_and_the_rest_load() {
        let bundle = r#"{"type": "bundle", "objects": [
            {"type": "indicator", "pattern": "[ipv4-addr:value = '10.0.0.1' AND ipv4-addr:value = '10.0.0.2']"},
            {"type": "indicator", "pattern": "[ipv4-addr:value = '10.0.0.3']"}
        ]}"#;
        let rows = materialise_stix(bundle.as_bytes(), "t", &["indicator".into()])
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        indicator_row(&rows, "10.0.0.3");
    }

    #[test]
    fn indicator_type_detection() {
        assert_eq!(
            indicator_type_from_pattern("[ipv4-addr:value = '1.2.3.4']"),
            "ipv4"
        );
        assert_eq!(
            indicator_type_from_pattern("[ipv6-addr:value = '::1']"),
            "ipv6"
        );
        assert_eq!(
            indicator_type_from_pattern("[domain-name:value = 'x.com']"),
            "domain"
        );
        assert_eq!(
            indicator_type_from_pattern("[file:hashes.'SHA-256' = 'abc']"),
            "hash"
        );
        assert_eq!(
            indicator_type_from_pattern("[url:value = 'http://x']"),
            "url"
        );
        assert_eq!(
            indicator_type_from_pattern("[email-addr:value = 'x@y']"),
            "email"
        );
        assert_eq!(
            indicator_type_from_pattern("[unknown:value = 'x']"),
            "unknown"
        );
    }

    #[test]
    fn tlp_extraction() {
        let markings = vec!["marking-definition--f88d31f6-486f-44da-b317-01333bde0b82".into()];
        assert_eq!(extract_tlp_from_markings(&markings), Some("amber"));

        let markings = vec!["marking-definition--5e57c739-391a-4eb3-b6be-7d15ca92d5ed".into()];
        assert_eq!(extract_tlp_from_markings(&markings), Some("red"));

        let markings: Vec<String> = vec![];
        assert_eq!(extract_tlp_from_markings(&markings), None);
    }

    /// Only a TLP marking definition's whole id is a TLP level: an id that
    /// shares its first eight characters with one, or a TLP id as part of a
    /// longer string, is some other marking.
    #[test]
    fn tlp_needs_the_whole_marking_id() {
        let levels = [
            ("613f2e26-407d-48c7-9eca-b8e91df99dc9", "white"),
            ("34098fce-860f-48ae-8e50-ebd3cc5e41da", "green"),
            ("f88d31f6-486f-44da-b317-01333bde0b82", "amber"),
            ("5e57c739-391a-4eb3-b6be-7d15ca92d5ed", "red"),
        ];
        for (uuid, level) in levels {
            let whole = format!("marking-definition--{uuid}");
            assert_eq!(
                extract_tlp_from_markings(std::slice::from_ref(&whole)),
                Some(level)
            );

            let lookalike = format!(
                "marking-definition--{}-0000-0000-0000-000000000000",
                &uuid[..8]
            );
            let longer = format!("x-{whole}");
            let statement = format!(
                "marking-definition--00000000-0000-4000-8000-{}",
                &uuid[..12]
            );
            for (case, other) in [
                ("lookalike", lookalike),
                ("longer", longer),
                ("statement", statement),
            ] {
                assert_eq!(
                    extract_tlp_from_markings(std::slice::from_ref(&other)),
                    None,
                    "the {case} form of the {level} marking is not a TLP level"
                );
            }
        }

        // The first reference that is a TLP level wins, whatever comes before it.
        let markings = vec![
            "marking-definition--00000000-0000-4000-8000-000000000000".to_string(),
            "marking-definition--34098fce-860f-48ae-8e50-ebd3cc5e41da".to_string(),
            "marking-definition--5e57c739-391a-4eb3-b6be-7d15ca92d5ed".to_string(),
        ];
        assert_eq!(extract_tlp_from_markings(&markings), Some("green"));
    }

    /// An indicator in CIDR notation is a network, and a bare address, a
    /// domain or an unparseable network is not.
    #[test]
    fn only_a_cidr_ip_indicator_is_a_network() {
        let cases = [
            ("ipv4-addr:value", "10.0.0.0/8", true),
            ("ipv6-addr:value", "2001:db8::/32", true),
            ("ipv4-addr:value", "10.1.2.3", false),
            ("ipv4-addr:value", "10.0.0.0/33", false),
            ("ipv4-addr:value", "not-a-network/8", false),
            ("domain-name:value", "10.0.0.0/8", false),
        ];
        for (path, value, network) in cases {
            assert_eq!(
                cidr_network(path, value).is_some(),
                network,
                "{path} {value}"
            );
        }
    }

    /// A bundle of indicators: two networks, a bare address, a network under a
    /// domain's path and an IPv6 network.
    fn network_bundle() -> Vec<u8> {
        let indicator = |id: u32, pattern: &str, confidence: u32| {
            serde_json::json!({
                "type": "indicator",
                "id": format!("indicator--{id}"),
                "pattern": pattern,
                "confidence": confidence,
            })
        };
        serde_json::to_vec(&serde_json::json!({
            "type": "bundle",
            "objects": [
                indicator(1, "[ipv4-addr:value = '10.0.0.0/8']", 10),
                indicator(2, "[ipv4-addr:value = '10.1.0.0/16']", 20),
                indicator(3, "[ipv4-addr:value = '192.0.2.7']", 30),
                indicator(4, "[domain-name:value = '10.0.0.0/8']", 40),
                indicator(5, "[ipv6-addr:value = '2001:db8::/32']", 50),
            ],
        }))
        .unwrap()
    }

    /// The `confidence` of every row an address lookup returns, sorted.
    fn confidences(
        table: &crate::enrichment::EnrichmentTable,
        conditions: &[(&str, &str)],
    ) -> Vec<i64> {
        use crate::enrichment::table::Condition;

        let conditions: Vec<Condition> = conditions
            .iter()
            .map(|(field, value)| Condition::Equals {
                field: KeyString::from(*field),
                value: Value::from(*value),
            })
            .collect();
        let mut found: Vec<i64> = table
            .find_rows(&conditions, true, None, None, None)
            .unwrap()
            .iter()
            .map(|row| row.get("confidence").and_then(Value::as_integer).unwrap())
            .collect();
        found.sort_unstable();
        found
    }

    fn network_table(key_columns: &[&str]) -> crate::enrichment::EnrichmentTable {
        let key_columns: Vec<String> = key_columns.iter().map(ToString::to_string).collect();
        let loaded = materialise_stix(&network_bundle(), "threats", &key_columns).unwrap();
        crate::enrichment::EnrichmentTable::new_hashmap(
            "threats",
            crate::enrichment::rows::Rows::new(loaded.rows, loaded.networks),
            key_columns,
            None,
            None,
            Arc::default(),
            Arc::from(loaded.columns),
        )
    }

    /// An address finds every indicator whose network holds it, as well as an
    /// indicator for the address itself, and the other conditions still hold.
    #[test]
    fn an_address_finds_the_indicators_whose_network_holds_it() {
        let table = network_table(&["indicator"]);
        let cases: [(&[(&str, &str)], &[i64]); 10] = [
            (&[("indicator", "10.1.2.3")], &[10, 20]),
            (&[("indicator", "10.9.9.9")], &[10]),
            (&[("indicator", "11.0.0.1")], &[]),
            (&[("indicator", "192.0.2.7")], &[30]),
            (&[("indicator", "192.0.2.8")], &[]),
            (&[("indicator", "2001:db8::1")], &[50]),
            (&[("indicator", "2001:db9::1")], &[]),
            // The network's own text is still an exact lookup, and it is also the
            // text of indicator 4, a domain.
            (&[("indicator", "10.0.0.0/8")], &[10, 40]),
            (
                &[("indicator", "10.0.0.0/8"), ("indicator_type", "ipv4")],
                &[10],
            ),
            // Another condition still has to hold: indicator 4 sits under a domain path.
            (
                &[("indicator", "10.1.2.3"), ("indicator_type", "ipv4")],
                &[10, 20],
            ),
        ];
        for (conditions, want) in cases {
            assert_eq!(confidences(&table, conditions), want, "{conditions:?}");
        }
        assert_eq!(
            confidences(
                &table,
                &[("indicator", "10.1.2.3"), ("indicator_type", "ipv6")]
            ),
            Vec::<i64>::new()
        );
        assert_eq!(
            confidences(&table, &[("indicator", "not an address")]),
            Vec::<i64>::new()
        );
    }

    /// Without the indicator column among the key columns the lookup scans,
    /// and finds the same rows.
    #[test]
    fn a_network_lookup_does_not_need_the_indicator_to_be_the_key() {
        let table = network_table(&["indicator_type"]);
        assert_eq!(confidences(&table, &[("indicator", "10.1.2.3")]), [10, 20]);
        assert_eq!(
            confidences(
                &table,
                &[("indicator_type", "ipv4"), ("indicator", "10.1.2.3")]
            ),
            [10, 20]
        );
    }

    #[test]
    fn load_stix_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stix.json");
        std::fs::write(&path, sample_stix_bundle()).unwrap();

        let rows = load_stix(path.to_str().unwrap(), "threats", &["indicator".into()])
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn load_stix_missing_file_errors() {
        assert!(load_stix("/nonexistent/stix.json", "t", &["indicator".into()]).is_err());
    }
}
