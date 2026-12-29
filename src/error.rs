// Project:   dfe-transform-vrl
// File:      src/error.rs
// Purpose:   Error types for the application
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Error types for dfe-transform-vrl.

use thiserror::Error;

/// Main error type.
#[derive(Error, Debug)]
pub enum Error {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("VRL compilation error: {0}")]
    VrlCompile(String),

    #[error("VRL runtime error: {0}")]
    VrlRuntime(String),

    #[error("VRL abort: {0}")]
    VrlAbort(String),

    #[error("Kafka error: {0}")]
    Kafka(String),

    #[error("serialisation error: {0}")]
    Serialisation(String),

    #[error("payload counts past the limit of {0} JSON values")]
    OverValueLimit(usize),

    #[error("YAML error: {0}")]
    Yaml(#[from] scalo::yaml::YamlError),

    #[error("validation error: {0}")]
    Validation(String),

    #[error("enrichment error: {0}")]
    Enrichment(String),
}

/// Result type alias using our Error.
pub type Result<T> = std::result::Result<T, Error>;
