//! Platt scaling, isotonic regression, Brier score and reliability diagrams.
//!
//! Status: interface skeleton only. This crate is part of Phase 4 of the
//! roadmap and deliberately contains no behaviour in the Phase 1 sprint. The
//! trait it will implement lives in `quant_domain`, so the rest of the system
//! can already be compiled and tested against the interface.

/// Roadmap phase in which this crate is implemented.
pub const PHASE: u8 = 4;

/// Name used in logs, metrics and the model registry.
pub const COMPONENT: &str = "calibration";

/// Every caller of an unimplemented phase must fail closed, never silently
/// fall back to a default. This error exists so that such a call cannot be
/// mistaken for success.
#[derive(Debug, thiserror::Error)]
#[error("{COMPONENT} is not implemented yet (roadmap phase {PHASE})")]
pub struct NotImplemented;

/// Helper for the eventual wiring code.
pub fn not_implemented<T>() -> Result<T, NotImplemented> {
    Err(NotImplemented)
}
