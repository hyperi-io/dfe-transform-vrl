// Project:   dfe-transform-vrl
// File:      src/enrichment/rows.rs
// Purpose:   One generation of a hash-map table's rows and the indexes built from them
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One generation of a hash-map table's rows.
//!
//! A refresh swaps a [`Rows`] in whole, so every index derived from the rows
//! changes with them and a lookup never reads the rows of one generation
//! through the index of another.

use std::net::IpAddr;
use std::sync::{Arc, OnceLock};

use scalo::grippo::ip::{Families, IpNetwork, IpSet};
use vrl::value::ObjectMap;

use crate::enrichment::table::{CompactKey, Condition, RowMap};

/// The CIDR indicators of a table: each network with the row that names it.
///
/// A lookup that pins one column to an IP address also finds the rows whose
/// network holds it, which the exact-text index can't: `10.1.2.3` against a
/// row for `10.0.0.0/8`.
#[derive(Debug, Default)]
pub struct Networks {
    /// The column the networks sit in, which an address lookup pins.
    column: String,
    /// Every network at once, so an address no row holds costs one search.
    set: Option<IpSet>,
    rows: Vec<(IpNetwork, Arc<ObjectMap>)>,
}

impl Networks {
    /// The networks of `rows`, found in `column`.
    pub fn new(column: &str, rows: Vec<(IpNetwork, Arc<ObjectMap>)>) -> Self {
        // IPv4 and IPv6 apart, as `IpNetwork::contains` reads them. A set that
        // won't build leaves every address to the per-network test.
        let set = IpSet::with_families(
            rows.iter()
                .map(|(network, _)| format!("{}/{}", network.addr(), network.prefix_len())),
            Families::Apart,
        )
        .ok();
        Self {
            column: column.to_string(),
            set,
            rows,
        }
    }

    /// The column the networks sit in.
    pub(crate) fn column(&self) -> &str {
        &self.column
    }

    /// The rows whose network holds the address `conditions` pin the networks'
    /// column to, none when they pin it to anything else.
    pub(crate) fn holding(
        &self,
        conditions: &[Condition],
    ) -> impl Iterator<Item = &Arc<ObjectMap>> {
        let address = conditions.iter().find_map(|condition| match condition {
            Condition::Equals { field, value } if field.as_str() == self.column() => {
                let text = std::str::from_utf8(value.as_bytes()?).ok()?;
                text.parse::<IpAddr>().ok()
            }
            _ => None,
        });
        let possible = address.filter(|ip| self.set.as_ref().is_none_or(|set| set.contains(*ip)));
        self.rows
            .iter()
            .filter(move |(network, _)| possible.is_some_and(|ip| network.contains(ip)))
            .map(|(_, row)| row)
    }
}

/// The rows of a hash-map table, and what a lookup derives from them.
pub struct Rows {
    /// Rows by exact key.
    exact: RowMap,
    /// Every row again by its key folded to lower case, which a
    /// case-insensitive lookup reads where the exact index can't answer it.
    /// Built once per generation, on the first read or by [`Rows::folded`].
    folded: OnceLock<RowMap>,
    networks: Networks,
}

impl Rows {
    /// A generation of `exact` rows, with the CIDR indicators among them.
    pub const fn new(exact: RowMap, networks: Networks) -> Self {
        Self {
            exact,
            folded: OnceLock::new(),
            networks,
        }
    }

    /// The rows by exact key.
    pub const fn exact(&self) -> &RowMap {
        &self.exact
    }

    /// The CIDR indicators.
    pub const fn networks(&self) -> &Networks {
        &self.networks
    }

    /// The rows by folded key, built on the first call.
    pub fn folded(&self, key_columns: &[String]) -> &RowMap {
        self.folded.get_or_init(|| {
            let mut folded = RowMap::default();
            for row in self.exact.values().flatten() {
                folded
                    .entry(CompactKey::from_row_folded(row, key_columns))
                    .or_default()
                    .push(Arc::clone(row));
            }
            folded
        })
    }

    /// Whether the folded index is built.
    pub fn is_folded(&self) -> bool {
        self.folded.get().is_some()
    }
}

impl From<RowMap> for Rows {
    fn from(exact: RowMap) -> Self {
        Self::new(exact, Networks::default())
    }
}
