// Project:   dfe-transform-vrl
// File:      tests/smoke.rs
// Purpose:   Startup smoke tests to catch init panics, missing deps, bad feature combos
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Smoke tests that exercise the compiled binary.
//!
//! These catch:
//! - Init panics from static initialisers or bad feature combos
//! - Missing native library dependencies (librdkafka, libssl)
//! - Broken CLI argument parsing
//! - Broken emit subcommands (Dockerfile, Helm, Compose, Contract)

// Shared with the integration and e2e binaries, so every spawn of the binary
// has its telemetry switched off by the one definition.
#[path = "common/offline.rs"]
mod offline;
#[path = "common/ports.rs"]
mod ports;

use dfe_transform_vrl::config::{Config, ENV_PREFIX};
use offline::binary;

#[test]
fn binary_help_exits_zero() {
    let output = binary()
        .arg("--help")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "--help should exit 0, got {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("dfe-transform-vrl"),
        "help output should contain binary name"
    );
}

#[test]
fn binary_version_exits_zero() {
    let output = binary()
        .arg("--version")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "--version should exit 0, got {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn config_check_without_config_fails() {
    let output = binary()
        .arg("config-check")
        .output()
        .expect("failed to execute binary");

    // Should fail because no config file exists at the default path
    assert!(
        !output.status.success(),
        "config-check without config should fail"
    );
}

#[test]
fn config_check_with_checked_in_fixture_exits_zero() {
    // Use the checked-in minimal fixture so this test doubles as drift
    // detection: if the loader schema changes and breaks minimal.yaml,
    // both this smoke test AND every other test using the fixture fail
    // together -- one consistent signal instead of inline-drift.
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/configs/minimal.yaml");

    assert!(
        fixture.exists(),
        "checked-in fixture missing: {}",
        fixture.display()
    );

    let output = binary()
        .arg("--config")
        .arg(fixture.to_str().expect("fixture path utf8"))
        .arg("config-check")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "config-check on tests/fixtures/configs/minimal.yaml should exit 0\n\
         stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// `config-check` prints the settings it will actually run with. Return the
/// value it reports for `key`, from the report -- NOT from the config dump
/// below it, which prints what was parsed rather than what took effect.
fn reported_setting(stderr: &str, key: &str) -> String {
    stderr
        .lines()
        .map(str::trim)
        .find_map(|line| line.strip_prefix(key))
        .map_or_else(
            || panic!("config-check reported no `{key}` line:\n{stderr}"),
            |rest| rest.trim().to_string(),
        )
}

/// The scalo-owned settings must reach the runtime through the env layer.
///
/// Walks the logger and metrics sections end to end, against the real binary,
/// with values that differ from every default -- so it fails
/// if the app stops seeding scalo's cascade, which is the state that left the
/// metrics address, the log level and the log format unsettable by any means.
#[test]
fn scalo_cascade_env_reaches_the_runtime() {
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/configs/minimal.yaml");

    let output = binary()
        .arg("--config")
        .arg(fixture.to_str().expect("fixture path utf8"))
        .arg("config-check")
        .env("DFE_TRANSFORM_VRL_LOGGER__LEVEL", "warn")
        .env("DFE_TRANSFORM_VRL_LOGGER__FORMAT", "json")
        .env("DFE_TRANSFORM_VRL_METRICS__ADDRESS", "127.0.0.1:19099")
        // Cleared so the assertions cannot pass on a higher-priority source.
        .env_remove("LOG_LEVEL")
        .env_remove("LOG_FORMAT")
        .env_remove("METRICS_ADDR")
        .output()
        .expect("failed to execute binary");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "config-check should exit 0\nstderr: {stderr}"
    );

    // Each value differs from the default it would fall back to -- info, the
    // otel-derived text, and 0.0.0.0:9090.
    assert_eq!(reported_setting(&stderr, "log_level"), "warn");
    assert_eq!(reported_setting(&stderr, "log_format"), "json");
    assert_eq!(reported_setting(&stderr, "metrics_addr"), "127.0.0.1:19099");
}

/// scalo's own sections take effect from the `--config` file.
///
/// scalo reads that file as its settings layer, so `logger` and `metrics`
/// written there reach the runtime with no env var set. It runs in an empty
/// directory, so no `.env` or `settings.yaml` can supply the values instead.
#[test]
fn scalo_sections_in_the_config_file_reach_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/configs/minimal.yaml");
    let config = dir.path().join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "{}\nlogger:\n  level: warn\nmetrics:\n  address: \"127.0.0.1:19098\"\n",
            std::fs::read_to_string(&fixture).unwrap()
        ),
    )
    .unwrap();

    let output = binary()
        .current_dir(dir.path())
        .arg("--config")
        .arg(config.to_str().expect("config path utf8"))
        .arg("config-check")
        // Cleared so the assertions cannot pass on a higher-priority source.
        .env_remove("LOG_LEVEL")
        .env_remove("METRICS_ADDR")
        .env_remove("DFE_TRANSFORM_VRL_LOGGER__LEVEL")
        .env_remove("DFE_TRANSFORM_VRL_METRICS__ADDRESS")
        .output()
        .expect("failed to execute binary");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "config-check should exit 0\nstderr: {stderr}"
    );

    // Each value differs from the default it would fall back to -- info and
    // 0.0.0.0:9090.
    assert_eq!(reported_setting(&stderr, "log_level"), "warn");
    assert_eq!(reported_setting(&stderr, "metrics_addr"), "127.0.0.1:19098");
}

/// Write a config carrying a `scaling:` section into `dir`, with a transform
/// program on disk, and return its path.
fn write_scaling_probe(dir: &std::path::Path) -> std::path::PathBuf {
    // A program on disk takes the run past scalo's idle gate, which sits
    // before the startup warnings (scalo-rs #69). The broker is never there.
    let transforms = dir.join("transforms");
    std::fs::create_dir(&transforms).unwrap();
    std::fs::write(transforms.join("100_probe.vrl"), ".marked = true\n").unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "pipeline:\n  name: warn-probe\n\
             source:\n  brokers: [\"127.0.0.1:9092\"]\n  topics: [\"in\"]\n  group_id: \"g\"\n\
             sink:\n  brokers: [\"127.0.0.1:9092\"]\n  topic: \"out\"\n\
             transforms:\n  dir: \"{}\"\n\
             scaling:\n  enabled: false\n",
            transforms.display()
        ),
    )
    .unwrap();
    config
}

/// Start `run` from `dir` with `args` and `envs`, and read its stderr until a line
/// satisfies `stop`, the process exits, or 30 s pass.
///
/// Returns whether `stop` matched, and every line read, including those that
/// arrive in the 200 ms after a match. The run never exits on its own, so it is
/// killed either way.
fn run_until(
    dir: &std::path::Path,
    args: &[&str],
    envs: &[(&str, &str)],
    stop: impl Fn(&str) -> bool,
) -> (bool, String) {
    use std::io::{BufRead, BufReader};
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::{Duration, Instant};

    let mut child = binary()
        .current_dir(dir)
        .args(args)
        .arg("run")
        .env("METRICS_ADDR", "127.0.0.1:0")
        // The topology line is logged at info, which a stricter level would hide.
        .env("LOG_LEVEL", "info")
        .env_remove("RUST_LOG")
        .envs(envs.iter().copied())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn binary");
    let stderr = child.stderr.take().expect("stderr is piped");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut seen = String::new();
    let mut matched = false;
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                matched = stop(&line);
                seen.push_str(&line);
                seen.push('\n');
                if matched {
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    break;
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    // A task racing the one that logged the matching line writes its own a few
    // milliseconds either side, so the lines in flight are read before the kill.
    if matched {
        let settled = Instant::now() + Duration::from_millis(200);
        while let Ok(line) = rx.recv_timeout(settled.saturating_duration_since(Instant::now())) {
            seen.push_str(&line);
            seen.push('\n');
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    (matched, seen)
}

/// A one-core limit still leaves a worker free beside a blocked one.
#[test]
fn the_runtime_has_at_least_two_workers() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_scaling_probe(dir.path());

    let (started, seen) = run_until(
        dir.path(),
        &["--config", config.to_str().unwrap()],
        &[("TOKIO_WORKER_THREADS", "1"), ("LOG_FORMAT", "json")],
        |line| line.contains("starting dfe-transform-vrl"),
    );

    assert!(started, "the run never logged its start\nstderr: {seen}");
    assert!(
        seen.lines()
            .any(|line| line.contains("starting dfe-transform-vrl")
                && line.contains("\"workers\":2")),
        "stderr: {seen}"
    );
}

/// A second bind of the metrics address would fail on a port that isn't 0.
#[test]
fn the_metrics_address_is_bound_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_scaling_probe(dir.path());
    let metrics = format!("127.0.0.1:{}", ports::free_port());

    let (started, seen) = run_until(
        dir.path(),
        &["--config", config.to_str().unwrap()],
        &[("METRICS_ADDR", &metrics)],
        |line| line.contains("readiness check wired"),
    );

    assert!(started && !seen.contains("in use"), "stderr: {seen}");
}

/// A `memory` section in the `--config` file reaches scalo's guard: it starts
/// with the file's limit.
#[test]
fn memory_section_in_the_config_file_reaches_the_guard() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_scaling_probe(dir.path());
    let mut body = std::fs::read_to_string(&config).unwrap();
    body.push_str("memory:\n  limit_bytes: 268435456\n");
    std::fs::write(&config, body).unwrap();

    let (reached, seen) = run_until(
        dir.path(),
        &["--config", config.to_str().unwrap()],
        &[],
        |line| line.contains("memory guard initialised"),
    );

    assert!(
        reached,
        "the run never initialised its guard\nstderr: {seen}"
    );
    assert!(
        seen.lines()
            .any(|line| line.contains("memory guard initialised") && line.contains("268435456")),
        "the file's `memory.limit_bytes` did not reach the guard\nstderr: {seen}"
    );
}

/// The settings `binary()` applies take effect in the running service.
///
/// A scalo release that renames one of the keys turns it into a no-op, and the
/// tests would go back to phoning home with nothing failing. scalo logs both
/// OTLP outcomes ahead of the topology line: metric push at info either way,
/// span export at info only when it is on.
#[test]
fn binary_helper_switches_telemetry_off() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_scaling_probe(dir.path());

    let (reached, seen) = run_until(
        dir.path(),
        &["--config", config.to_str().unwrap()],
        &[],
        |line| line.contains("DFE topology"),
    );

    assert!(reached, "the run never logged its topology\nstderr: {seen}");
    assert!(
        seen.contains("OTLP metric push disabled"),
        "expected `OTLP metric push disabled` in the startup log\nstderr: {seen}"
    );
    assert!(
        !seen.contains("OTLP span export enabled"),
        "span export started\nstderr: {seen}"
    );
    assert!(
        !seen.contains("version check ON"),
        "the version check announced itself\nstderr: {seen}"
    );
}

/// The chart library renders only the contract version its own scalo release writes.
#[test]
fn the_chart_library_is_the_locked_scalo_version() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let ci = scalo::yaml::from_path::<serde_json::Value>(
        &root.join(".hyperi-ci.yaml"),
        scalo::yaml::Profile::Config,
    )
    .unwrap();
    let lock = std::fs::read_to_string(root.join("Cargo.lock")).unwrap();
    let locked = lock
        .split_once("name = \"scalo\"\nversion = \"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .expect("Cargo.lock holds scalo")
        .0;

    assert_eq!(ci["release"]["helm"]["library"].as_str(), Some(locked));
}

/// `text` with the first commented-out block headed `key:` turned on.
fn uncomment(text: &str, key: &str) -> String {
    let start = text
        .find(&format!("\n# {key}:\n"))
        .unwrap_or_else(|| panic!("no commented-out `{key}` block"));
    let (before, rest) = text.split_at(start + 1);
    let (block, after) = rest.split_at(rest.find("\n\n").unwrap_or(rest.len()));
    let block: Vec<&str> = block
        .lines()
        .map(|line| line.strip_prefix("# ").unwrap_or(line))
        .collect();
    format!("{before}{}{after}", block.join("\n"))
}

/// The example with its blocks uncommented and the README's smallest config hold
/// no unknown key, and `config-check` accepts both.
#[test]
fn the_documented_configs_pass_config_check() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let read = |name: &str| std::fs::read_to_string(root.join(name)).unwrap();

    let mut example = read("config.example.yaml");
    for key in ["source", "sink", "transforms", "dlq", "vrl"] {
        example = uncomment(&example, key);
    }
    let readme = read("README.md");
    let smallest = readme
        .split_once("The smallest config")
        .and_then(|(_, rest)| rest.split_once("```yaml\n"))
        .and_then(|(_, rest)| rest.split_once("\n```"))
        .expect("the README's quick start has a yaml block")
        .0;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    let path = path.to_str().unwrap();
    for (name, text) in [
        ("config.example.yaml", example.as_str()),
        ("README.md", smallest),
    ] {
        std::fs::write(path, text).unwrap();
        scalo::config::load_typed_strict::<Config>(path, ENV_PREFIX)
            .unwrap_or_else(|e| panic!("{name}: {e}"));

        let output = binary()
            .args(["--config", path, "config-check"])
            .output()
            .expect("failed to execute binary");
        assert!(
            output.status.success(),
            "{name}: config-check should exit 0\nstderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// The committed Dockerfile is `emit-dockerfile` output, byte for byte, so a
/// contract change that was never regenerated cannot ship a stale image.
#[test]
fn checked_in_dockerfile_matches_emit_dockerfile() {
    let output = binary()
        .arg("emit-dockerfile")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "emit-dockerfile should exit 0\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Dockerfile");
    let on_disk = std::fs::read_to_string(&path).expect("read the committed Dockerfile");
    let emitted = String::from_utf8(output.stdout).expect("emit-dockerfile prints UTF-8");
    assert_eq!(
        on_disk, emitted,
        "the committed Dockerfile does not match emit-dockerfile -- regenerate with: \
         `dfe-transform-vrl emit-dockerfile > Dockerfile`"
    );
}

/// The release profile unwinds, or `run_vrl` cannot catch a vrl panic and one
/// record aborts the process. CI tests the debug profile, so this reads the
/// manifest.
#[test]
fn the_release_profile_unwinds_on_a_panic() {
    let manifest = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
    )
    .expect("read Cargo.toml");
    let release = manifest
        .split("\n[")
        .find(|section| section.starts_with("profile.release]"))
        .expect("Cargo.toml has a [profile.release] section");
    assert!(
        release
            .lines()
            .any(|line| line.trim() == r#"panic = "unwind""#),
        "[profile.release] must set panic = \"unwind\":\n[{release}"
    );
}

#[test]
fn emit_compose_outputs_yaml() {
    let output = binary()
        .arg("emit-compose")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "emit-compose should exit 0\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("image:") || stdout.contains("services:"),
        "compose output should contain Docker Compose structure"
    );
}

#[test]
fn emit_contract_outputs_json() {
    let output = binary()
        .arg("emit-contract")
        .output()
        .expect("failed to execute binary");

    assert!(
        output.status.success(),
        "emit-contract should exit 0\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    // Contract is JSON -- should parse
    let parsed: Result<serde_json::Value, _> = serde_json::from_str(&stdout);
    assert!(
        parsed.is_ok(),
        "emit-contract should produce valid JSON: {stdout}",
    );
}

/// The reloader watches the file the process loaded, whichever way it was named.
#[test]
fn a_config_file_named_by_the_env_is_watched() {
    let dir = tempfile::tempdir().unwrap();
    let transforms = dir.path().join("vrl");
    std::fs::create_dir(&transforms).unwrap();
    std::fs::write(transforms.join("100_transform.vrl"), ".seen = true\n").unwrap();
    let config = dir.path().join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "pipeline:\n  name: watched\n\
             source:\n  transport: direct\n  listen: \"127.0.0.1:0\"\n\
             sink:\n  transport: direct\n  endpoint: \"http://127.0.0.1:1\"\n\
             transforms:\n  dir: \"{}\"\n\
             dlq:\n  file:\n    path: \"{}\"\n",
            transforms.display(),
            dir.path().join("dlq").display()
        ),
    )
    .unwrap();

    // A write made before the reloader's first read becomes its baseline, so the
    // broken file is rewritten until the run ends.
    let (ready, rewrite) = std::sync::mpsc::channel::<()>();
    let path = config.clone();
    let writer = std::thread::spawn(move || {
        let pause = std::time::Duration::from_secs(1);
        if rewrite.recv().is_ok() {
            for edit in 0u32.. {
                std::fs::write(&path, format!("sink: [ # {edit}\n")).unwrap();
                if rewrite.recv_timeout(pause) != Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                    break;
                }
            }
        }
    });

    let envs = [("DFE_TRANSFORM_VRL_CONFIG", config.to_str().unwrap())];
    let (reached, seen) = run_until(dir.path(), &[], &envs, |line| {
        if line.contains("pipeline ready") {
            ready.send(()).unwrap();
        }
        line.contains("Config reload failed")
    });
    drop(ready);
    writer.join().unwrap();
    assert!(reached, "the edit was never read:\n{seen}");
}
