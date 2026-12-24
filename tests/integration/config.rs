// Project:   dfe-transform-vrl
// File:      tests/integration/config.rs
// Purpose:   Integration tests -- config loading and cascade
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Integration tests for configuration loading, YAML fixtures, and validation.

use dfe_transform_vrl::config::{Config, ENV_PREFIX};

fn fixture_path(name: &str) -> String {
    let manifest = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    format!("{manifest}/tests/fixtures/configs/{name}")
}

/// The config the binary loads from `--config <path>`, with the error as its text.
fn load(path: &str) -> Result<Config, String> {
    scalo::config::load_typed::<Config>(Some(path), ENV_PREFIX).map_err(|e| e.to_string())
}

#[test]
fn test_load_minimal_config() {
    let config = load(&fixture_path("minimal.yaml")).unwrap();
    assert_eq!(config.pipeline.name, "test-pipeline");
    assert_eq!(config.pipeline.batch_size, 100);
    assert_eq!(config.pipeline.batch_timeout_ms, 50);
    assert_eq!(config.source.brokers, vec!["localhost:9092"]);
    assert_eq!(config.source.topics, vec!["test-input"]);
    assert_eq!(config.source.group_id, "test-group");
    assert_eq!(config.sink.topic, "test-output");
}

#[test]
fn test_load_sasl_config() {
    let config = load(&fixture_path("with_sasl.yaml")).unwrap();
    assert_eq!(config.pipeline.name, "prod-pipeline");
    assert_eq!(config.pipeline.batch_size, 5000);
    assert!(config.source.sasl.enabled);
    assert_eq!(config.source.sasl.mechanism, "scram_sha_512");
    // The file-sourced password arrives as written, not as the redaction constant.
    assert_eq!(
        config.source.sasl.password.expose(),
        "placeholder-not-a-secret"
    );
    assert!(config.source.tls.enabled);
    assert!(config.sink.sasl.enabled);
    assert!(config.sink.tls.enabled);
    assert_eq!(config.sink.compression, "zstd");
    assert_eq!(config.sink.key_field, ".org_id");
}

#[test]
fn test_minimal_config_validates() {
    let config = load(&fixture_path("minimal.yaml")).unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn test_sasl_config_validates() {
    let config = load(&fixture_path("with_sasl.yaml")).unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn test_default_config_fields() {
    let config = load(&fixture_path("minimal.yaml")).unwrap();
    assert!(!config.source.sasl.enabled);
    assert!(!config.source.tls.enabled);
}

#[test]
fn test_nonexistent_explicit_config_names_the_missing_path() {
    // An explicit `--config <path>` fails fast: falling back to defaults hid
    // mount-path typos and surfaced as a misleading "sink.topic must not be
    // empty" several stages later.
    let msg = load("/nonexistent/config.yaml").unwrap_err();
    assert!(
        msg.contains("/nonexistent/config.yaml"),
        "error must include the actual missing path, got: {msg}"
    );
}

/// `config-check` run by the binary from `dir` with `args` and `envs` set, returning what it printed.
///
/// Both spellings of the two settings the tests drive are cleared first, so the
/// caller's own environment cannot reach the result.
fn config_check_with(dir: &std::path::Path, args: &[&str], envs: &[(&str, &str)]) -> String {
    let out = crate::offline::binary()
        .args(args)
        .arg("config-check")
        .current_dir(dir)
        .env_remove("DFE_TRANSFORM_PIPELINE_NAME")
        .env_remove("DFE_TRANSFORM_SINK_TOPIC")
        .env_remove("DFE_TRANSFORM_VRL_PIPELINE_NAME")
        .env_remove("DFE_TRANSFORM_VRL_SINK_TOPIC")
        .envs(envs.iter().copied())
        .output()
        .expect("the binary runs");
    let printed = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "config-check failed:\n{printed}");
    printed
}

/// A project directory whose config file names the sink topic `from_the_file`.
fn project_with_config() -> tempfile::TempDir {
    let root = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(
        root.path().join("config.yaml"),
        "sink:\n  topic: from_the_file\ntransforms:\n  dir: /etc/dfe-transform-vrl/transforms\n",
    )
    .expect("project config");
    root
}

/// Only `DFE_TRANSFORM_VRL_` is read: the shared `DFE_TRANSFORM_` names, and the
/// other transform apps' prefixes that begin with it, no longer reach this app.
#[test]
fn only_the_dfe_transform_vrl_prefix_is_read() {
    let project = project_with_config();
    let config = project.path().join("config.yaml");
    let args = ["--config", config.to_str().expect("utf8 path")];
    let cases: [(&str, &[(&str, &str)], &str); 4] = [
        (
            "flat name",
            &[("DFE_TRANSFORM_VRL_SINK_TOPIC", "from_new")],
            "from_new",
        ),
        (
            "nested name",
            &[("DFE_TRANSFORM_VRL_SINK__TOPIC", "from_new_nested")],
            "from_new_nested",
        ),
        (
            "old flat name is ignored",
            &[("DFE_TRANSFORM_SINK_TOPIC", "from_old")],
            "from_the_file",
        ),
        (
            "old nested name is ignored",
            &[("DFE_TRANSFORM_SINK__TOPIC", "from_old_nested")],
            "from_the_file",
        ),
    ];
    for (label, envs, expected) in cases {
        let printed = config_check_with(project.path(), &args, envs);
        assert!(
            printed.contains(expected),
            "{label}: {expected:?} not in:\n{printed}"
        );
        assert!(
            !printed.contains("from_old"),
            "{label}: an old name reached the config:\n{printed}"
        );
    }
}

/// A misspelt key under `dlq:` is reported as one anywhere else is.
#[test]
fn a_misspelt_key_is_reported_by_its_dotted_path() {
    let project = tempfile::TempDir::new().expect("tempdir");
    let config = project.path().join("config.yaml");
    std::fs::write(
        &config,
        "sink:\n  topic: t\n  topik: t\ntransforms:\n  dir: /etc/transforms\n\
         dlq:\n  kafka:\n    comon_topic: t\n  file:\n    paht: /tmp/dead\n",
    )
    .expect("config file");

    let args = ["--config", config.to_str().expect("utf8 path")];
    let printed = config_check_with(project.path(), &args, &[]);
    for key in ["sink.topik", "dlq.kafka.comon_topic", "dlq.file.paht"] {
        assert!(
            printed
                .lines()
                .any(|line| line.contains("unknown config key ignored") && line.contains(key)),
            "{key} not reported:\n{printed}"
        );
    }
}

/// With no `--config` the binary reads scalo's cascade, which finds files by
/// fixed base name, so a `config.yaml` in the working directory is not read.
#[test]
fn a_config_yaml_in_the_working_directory_is_not_read() {
    let project = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(
        project.path().join("config.yaml"),
        "pipeline:\n  name: from_the_working_directory\n",
    )
    .expect("project config");

    let printed = config_check_with(
        project.path(),
        &[],
        &[("DFE_TRANSFORM_VRL_SINK_TOPIC", "from_the_env")],
    );
    assert!(
        printed.contains("from_the_env"),
        "the env layer did not reach the config:\n{printed}"
    );
    assert!(
        !printed.contains("from_the_working_directory"),
        "a config.yaml in the working directory was read:\n{printed}"
    );
}

/// The binary reads the `.env` in its working directory and no other.
///
/// A `.env` in a parent directory belongs to whatever project sits above, so a
/// search up the tree loads another project's settings and credentials. A
/// `.env` is read only when no `--config` names a file.
#[test]
fn a_dotenv_in_a_parent_directory_is_not_loaded() {
    let root = tempfile::TempDir::new().expect("tempdir");
    let project = root.path().join("project");
    std::fs::create_dir(&project).expect("project dir");
    std::fs::write(
        root.path().join(".env"),
        "DFE_TRANSFORM_VRL_PIPELINE_NAME=from_parent_dotenv\n",
    )
    .expect("parent .env");

    let printed = config_check_with(
        &project,
        &[],
        &[("DFE_TRANSFORM_VRL_SINK_TOPIC", "from_the_env")],
    );
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );

    // The project's own .env still loads.
    std::fs::write(
        project.join(".env"),
        "DFE_TRANSFORM_VRL_SINK_TOPIC=from_project_dotenv\n",
    )
    .expect("project .env");
    let printed = config_check_with(&project, &[], &[]);
    assert!(
        printed.contains("from_project_dotenv"),
        "the project's own .env did not reach the config"
    );
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );
}

/// Every memory-guard variable `.env.example` documents is one the runtime
/// reads, under the prefix the runtime reads it with.
#[test]
fn env_example_memory_guard_vars_reach_the_guard() {
    use clap::Parser;
    use scalo::cli::ServiceApp;
    use scalo::memory::MemoryGuardConfig;

    let manifest = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    let example = std::fs::read_to_string(format!("{manifest}/.env.example")).unwrap();
    let documented: Vec<String> = example
        .lines()
        .filter_map(|line| line.trim_start_matches('#').trim().split_once('='))
        .map(|(name, _)| name.to_string())
        .filter(|name| name.contains("_MEMORY_"))
        .collect();
    assert_eq!(
        documented.len(),
        3,
        "the example documents the three memory-guard settings: {documented:?}"
    );

    // The ServiceRuntime builds its guard with `MemoryGuardConfig::from_env(env_prefix)`.
    let prefix = dfe_transform_vrl::cli::App::parse_from(["dfe-transform-vrl"])
        .env_prefix()
        .to_string();

    for name in documented {
        let (sentinel, read): (&str, fn(&MemoryGuardConfig) -> String) =
            match name.rsplit_once("_MEMORY_").map(|(_, setting)| setting) {
                Some("LIMIT_BYTES") => ("123456789", |c| c.limit_bytes.to_string()),
                Some("PRESSURE_THRESHOLD") => ("0.5", |c| c.pressure_threshold.to_string()),
                Some("CGROUP_HEADROOM") => ("0.5", |c| c.cgroup_headroom.to_string()),
                other => panic!("{name}: the memory guard has no setting {other:?}"),
            };
        let config = temp_env::with_var(&name, Some(sentinel), || {
            MemoryGuardConfig::from_env(&prefix)
        });
        assert_eq!(
            read(&config),
            sentinel,
            "{name} is documented in .env.example but the memory guard never reads it"
        );
    }
}
