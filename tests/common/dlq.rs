// Project:   dfe-transform-vrl
// File:      tests/common/dlq.rs
// Purpose:   Reading back what the file DLQ wrote
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The file DLQ's entries, for the integration and e2e tests.

/// Every DLQ entry written under `dir`, decoded from its NDJSON files.
pub fn dlq_entries(dir: &std::path::Path) -> Vec<scalo::dlq::DlqEntry> {
    let mut entries = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if let Ok(text) = std::fs::read_to_string(&path) {
                entries.extend(text.lines().filter_map(|l| serde_json::from_str(l).ok()));
            }
        }
    }
    entries
}
