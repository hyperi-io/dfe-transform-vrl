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
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            // The last line is a write still under way until its newline lands.
            let whole = text.rfind('\n').map_or("", |end| &text[..end]);
            entries.extend(whole.lines().map(|l| {
                serde_json::from_str::<scalo::dlq::DlqEntry>(l)
                    .unwrap_or_else(|e| panic!("{}: {e}: {l}", path.display()))
            }));
        }
    }
    entries
}
