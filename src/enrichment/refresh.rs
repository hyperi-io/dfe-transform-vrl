// Project:   dfe-transform-vrl
// File:      src/enrichment/refresh.rs
// Purpose:   Background refresh for enrichment tables with periodic reload
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Spawns per-table tokio tasks that periodically reload enrichment data
//! and atomically swap the inner `FxHashMap` via `ArcSwap`.
//!
//! Fail-safe: on reload failure, keeps existing data and logs the error. A
//! reload over the table's `max_bytes` is a failure too, found once the new
//! rows are built, so the old and new rows are both held until it is refused.
//! A refresh interval under 60 seconds, or a refresh on an MMDB table, is
//! refused by `Config::validate`.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::config::EnrichmentSourceConfig;
use crate::enrichment::loader;
use crate::enrichment::registry::EnrichmentRegistry;
use crate::enrichment::rows::Rows;
use crate::metrics::TransformMetrics;

/// Spawn background refresh tasks for all tables that have refresh config.
///
/// Each refreshable table gets its own tokio task that sleeps for
/// `interval_secs` then reloads and swaps. Tasks shut down when `shutdown`
/// is cancelled.
pub fn start_refresh_tasks(
    registry: &Arc<EnrichmentRegistry>,
    metrics: &Arc<TransformMetrics>,
    shutdown: &CancellationToken,
) {
    for table in registry.tables() {
        let Some(refresh) = table.refresh_config() else {
            continue;
        };
        let Some(source) = table.source_config() else {
            continue;
        };

        let interval_secs = refresh.interval_secs;
        let table_name = table.name().to_string();
        let source = source.clone();
        let key_columns: Vec<String> = table
            .key_columns()
            .map_or_else(Vec::new, <[String]>::to_vec);
        let schema = Arc::clone(table.schema());
        let reg = Arc::clone(registry);
        let m = Arc::clone(metrics);
        let shutdown = shutdown.clone();

        tokio::spawn(async move {
            let mut timer = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            // Skip the first immediate tick (data was just loaded at startup)
            timer.tick().await;

            loop {
                tokio::select! {
                    () = shutdown.cancelled() => {
                        info!(table = %table_name, "refresh task shutting down");
                        break;
                    }
                    _ = timer.tick() => {
                        let reg = Arc::clone(&reg);
                        let name = table_name.clone();
                        let src = source.clone();
                        let cols = key_columns.clone();
                        let sch = Arc::clone(&schema);
                        let metrics = Arc::clone(&m);
                        let started = std::time::Instant::now();
                        let reload = tokio::task::spawn_blocking(move || {
                            reload_table(&reg, &name, &src, &cols, &sch, &metrics);
                        });
                        finish_reload(reload, &table_name, started, &m).await;
                    }
                }
            }
        });

        info!(
            table = %table.name(),
            interval_secs,
            "started enrichment refresh task"
        );
    }
}

/// Wait for a reload, and count one that panicked as failed.
async fn finish_reload(
    reload: tokio::task::JoinHandle<()>,
    table_name: &str,
    started: std::time::Instant,
    metrics: &TransformMetrics,
) {
    if let Err(e) = reload.await {
        error!(table = %table_name, error = %e, "enrichment refresh panicked, keeping existing data");
        metrics.record_enrichment_reload(table_name, started.elapsed().as_secs_f64(), false);
    }
}

/// Reload a single table from its source config and swap the data.
fn reload_table(
    registry: &EnrichmentRegistry,
    table_name: &str,
    source: &EnrichmentSourceConfig,
    key_columns: &[String],
    schema: &loader::ColumnSchema,
    metrics: &TransformMetrics,
) {
    let start = std::time::Instant::now();

    let result = loader::load_from_source(source, table_name, key_columns, schema);

    let elapsed = start.elapsed().as_secs_f64();

    match result {
        // Only the rows are swapped. The column list stays as loaded at
        // startup, because the compile-time condition check already ran
        // against it and a running program cannot be re-validated.
        Ok(new_data) => {
            if let Some(table) = registry.get_table(table_name) {
                let estimated = loader::estimate_table_bytes(&new_data.rows);
                if let Err(e) = table.check_max_bytes(estimated) {
                    error!(table = %table_name, error = %e, "enrichment refresh refused, keeping existing data");
                    metrics.record_enrichment_reload(table_name, elapsed, false);
                    return;
                }
                if let Err(e) = table.swap_hashmap(Rows::new(new_data.rows, new_data.networks)) {
                    error!(table = %table_name, error = %e, "enrichment swap failed");
                    metrics.record_enrichment_reload(table_name, elapsed, false);
                    return;
                }
                metrics.record_enrichment_reload(table_name, elapsed, true);
                metrics.set_enrichment_rows(table_name, table.row_count());
                info!(table = %table_name, elapsed_ms = %(elapsed * 1000.0), "enrichment table refreshed");
            }
        }
        Err(e) => {
            error!(
                table = %table_name,
                error = %e,
                "enrichment refresh failed, keeping existing data"
            );
            metrics.record_enrichment_reload(table_name, elapsed, false);
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::cloned_ref_to_slice_refs,
    clippy::redundant_clone,
    clippy::missing_docs_in_private_items,
    clippy::doc_markdown
)]
mod tests {
    use super::*;
    use crate::config::loader::{EnrichmentTableConfig, RefreshConfig};
    use std::fmt::Write as _;
    use std::io::Write;

    /// The refresh tests declare no column types.
    static NO_SCHEMA: std::sync::LazyLock<loader::ColumnSchema> =
        std::sync::LazyLock::new(loader::ColumnSchema::default);

    /// Build a temp CSV file we can reload against.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        let mut f = std::fs::File::create(&path).unwrap();
        write!(f, "{content}").unwrap();
        path
    }

    /// Standard no-op metrics used by reload_table.
    fn make_metrics() -> Arc<TransformMetrics> {
        Arc::new(TransformMetrics::default())
    }

    #[test]
    fn reload_table_succeeds_with_csv_source() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(
            dir.path(),
            "geo.csv",
            "ip,country\n1.2.3.4,AU\n5.6.7.8,NZ\n",
        );

        // Build a registry with a single CSV-backed table
        let table_cfg = EnrichmentTableConfig {
            name: "geo".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["ip".to_string()],
            max_bytes: None,
            refresh: Some(RefreshConfig { interval_secs: 60 }),
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg.clone()]).unwrap();
        let reg_arc = registry.into_arc();

        let metrics = make_metrics();

        // Trigger a reload
        reload_table(
            &reg_arc,
            "geo",
            &table_cfg.source.clone().unwrap(),
            &table_cfg.key_columns,
            &NO_SCHEMA,
            &metrics,
        );

        // Table should still exist and be populated
        let table = reg_arc.get_table("geo").unwrap();
        assert_eq!(table.row_count(), Some(2));
    }

    #[test]
    fn reload_table_mmdb_source_returns_error_gracefully() {
        // Build a registry with ANY loadable table so the registry isn't empty.
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "t.csv", "k,v\na,1\n");
        let table_cfg = EnrichmentTableConfig {
            name: "trap".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["k".to_string()],
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg]).unwrap();
        let reg_arc = registry.into_arc();
        let metrics = make_metrics();

        // Mmdb source path -- reload_table should fail gracefully and NOT
        // swap the existing data.
        let mmdb_source = EnrichmentSourceConfig::Mmdb {
            path: "/nonexistent/geo.mmdb".to_string(),
        };
        reload_table(&reg_arc, "trap", &mmdb_source, &[], &NO_SCHEMA, &metrics);

        // Table is still there with its original CSV data
        let table = reg_arc.get_table("trap").unwrap();
        assert_eq!(table.row_count(), Some(1));
    }

    #[test]
    fn reload_table_missing_file_preserves_existing_data() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "ok.csv", "k,v\nhello,world\n");
        let table_cfg = EnrichmentTableConfig {
            name: "data".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["k".to_string()],
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg]).unwrap();
        let reg_arc = registry.into_arc();
        let metrics = make_metrics();

        // Reload from a source that doesn't exist -- fail-safe should
        // keep the old row.
        let bad_source = EnrichmentSourceConfig::File {
            path: "/nonexistent/path/data.csv".to_string(),
            format: None,
        };
        reload_table(
            &reg_arc,
            "data",
            &bad_source,
            &["k".to_string()],
            &NO_SCHEMA,
            &metrics,
        );

        let table = reg_arc.get_table("data").unwrap();
        assert_eq!(
            table.row_count(),
            Some(1),
            "reload failure must not wipe existing data"
        );
    }

    #[test]
    fn reload_table_swaps_to_new_data_on_success() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "v1.csv", "k,v\nx,1\n");
        let table_cfg = EnrichmentTableConfig {
            name: "swap".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["k".to_string()],
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg.clone()]).unwrap();
        let reg_arc = registry.into_arc();
        let metrics = make_metrics();

        // Assert initial state
        let table = reg_arc.get_table("swap").unwrap();
        assert_eq!(table.row_count(), Some(1));

        // Now write a new CSV with more rows and reload
        let csv2 = write_csv(dir.path(), "v2.csv", "k,v\nx,1\ny,2\nz,3\n");
        let new_source = EnrichmentSourceConfig::File {
            path: csv2.to_string_lossy().to_string(),
            format: None,
        };
        reload_table(
            &reg_arc,
            "swap",
            &new_source,
            &["k".to_string()],
            &NO_SCHEMA,
            &metrics,
        );

        let table = reg_arc.get_table("swap").unwrap();
        assert_eq!(
            table.row_count(),
            Some(3),
            "table should reflect new rows post-reload"
        );
    }

    /// A reload that materialises past the table's `max_bytes` is refused, and
    /// the table keeps the rows it had, as a load past it fails startup.
    #[test]
    fn a_reload_past_max_bytes_keeps_the_existing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "t.csv", "k,v\na,1\n");
        let source = EnrichmentSourceConfig::File {
            path: csv.to_string_lossy().to_string(),
            format: None,
        };
        let unbounded = EnrichmentTableConfig {
            name: "bounded".to_string(),
            source: Some(source.clone()),
            key_columns: vec!["k".to_string()],
            ..Default::default()
        };
        let one_row = crate::enrichment::EnrichmentRegistry::load(&[unbounded.clone()])
            .unwrap()
            .get_table("bounded")
            .unwrap()
            .estimated_bytes();
        let table_cfg = EnrichmentTableConfig {
            max_bytes: Some(one_row),
            ..unbounded
        };
        let reg_arc = crate::enrichment::EnrichmentRegistry::load(&[table_cfg])
            .unwrap()
            .into_arc();

        let rows = (0..100).fold(String::from("k,v\n"), |mut csv, i| {
            let _ = writeln!(csv, "key{i},{i}");
            csv
        });
        write_csv(dir.path(), "t.csv", &rows);
        reload_table(
            &reg_arc,
            "bounded",
            &source,
            &["k".to_string()],
            &NO_SCHEMA,
            &make_metrics(),
        );

        let table = reg_arc.get_table("bounded").unwrap();
        assert_eq!(
            table.row_count(),
            Some(1),
            "an oversized reload must not replace the table"
        );
    }

    #[test]
    fn start_refresh_tasks_skips_tables_without_refresh_config() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "static.csv", "k,v\na,1\n");
        let table_cfg = EnrichmentTableConfig {
            name: "static_table".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["k".to_string()],
            refresh: None, // No refresh config
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg]).unwrap();
        let reg_arc = registry.into_arc();
        let metrics = make_metrics();

        start_refresh_tasks(&reg_arc, &metrics, &CancellationToken::new());
        assert_eq!(Arc::strong_count(&reg_arc), 1, "a task was started");
    }

    #[tokio::test]
    async fn start_refresh_tasks_spawns_and_shuts_down_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "refreshable.csv", "k,v\na,1\n");
        let table_cfg = EnrichmentTableConfig {
            name: "refreshable".to_string(),
            source: Some(EnrichmentSourceConfig::File {
                path: csv.to_string_lossy().to_string(),
                format: None,
            }),
            key_columns: vec!["k".to_string()],
            refresh: Some(RefreshConfig { interval_secs: 60 }),
            ..Default::default()
        };
        let registry = crate::enrichment::EnrichmentRegistry::load(&[table_cfg]).unwrap();
        let reg_arc = registry.into_arc();
        let metrics = make_metrics();
        let shutdown = CancellationToken::new();

        start_refresh_tasks(&reg_arc, &metrics, &shutdown);
        assert_eq!(Arc::strong_count(&reg_arc), 2, "no task was started");

        // The task drops its registry handle as it ends.
        shutdown.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while Arc::strong_count(&reg_arc) > 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refresh task outlived the shutdown");
    }

    #[test]
    fn a_refresh_that_panics_counts_as_a_failed_reload() {
        let capture = crate::metrics::capture::Capture::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        metrics::with_local_recorder(&capture, || {
            runtime.block_on(async {
                let reload = tokio::task::spawn_blocking(|| panic!("reload"));
                finish_reload(reload, "geo", std::time::Instant::now(), &make_metrics()).await;
            });
        });
        assert_eq!(
            capture.counter(
                "enrichment_reload_total",
                &[("table", "geo"), ("result", "error")]
            ),
            Some(1)
        );
    }
}
