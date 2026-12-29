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
//!   3. Config file named by `--config` or `DFE_TRANSFORM_VRL_CONFIG`
//!   4. Hard-coded defaults
//!
//! With no file named, `./.env` (never a parent's) joins layer 2, and layer 3 is
//! `settings.{env}.yaml`, `settings.yaml` and `defaults.yaml`, highest first,
//! from scalo's standard locations.
//!
//! [`Config`] loads through `scalo::config::load_typed`, which also seeds
//! scalo's own cascade (`metrics`, `logger`, `memory`, `scaling` and the other
//! runtime sections) with the same file as its settings layer.

pub mod loader;
pub mod validate;

pub use loader::{
    Config, ENV_PREFIX, EnrichmentSourceConfig, EnrichmentTableConfig, FileFormat, PipelineConfig,
    RefreshConfig, SaslConfig, SaslMechanism, SinkConfig, SourceConfig, TlsConfig, TransformConfig,
    Transport, VrlConfig,
};
