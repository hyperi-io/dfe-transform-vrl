// Project:   dfe-transform-vrl
// File:      src/config/mod.rs
// Purpose:   Configuration module -- loading and validation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration loading and validation.
//!
//! Configuration cascade (highest to lowest priority):
//!   1. CLI args (--config, --log-level, etc.)
//!   2. Environment variables (`DFE_TRANSFORM_VRL_*`)
//!   3. `./.env` in the working directory, never a parent's
//!   4. Config file specified by `--config`
//!   5. Hard-coded defaults
//!
//! [`Config`] loads through `scalo::config::load_typed`, which also seeds
//! scalo's own cascade (`metrics`, `logger`, `memory`, `scaling` and the other
//! runtime sections) with the same file as its settings layer.

pub mod hot;
pub mod loader;
pub mod validate;

pub use hot::HotConfig;
pub use loader::{
    Config, ENV_PREFIX, EnrichmentSourceConfig, EnrichmentTableConfig, FileFormat, INERT_SETTINGS,
    InertSetting, PipelineConfig, RefreshConfig, SaslConfig, SaslMechanism, SinkConfig,
    SourceConfig, TlsConfig, TransformConfig, Transport,
};
