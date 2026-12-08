//! x0xling — x0phi the wandering zocksling.
//!
//! Core state, networking, storage, and personality live in library modules
//! so the CLI binary stays a thin dispatch layer.

pub mod app;
pub mod commands;
pub mod deps;
pub mod interactive;
pub mod jobbie;
pub mod net;
pub mod nmtb;
pub mod persist;
pub mod personality;
pub mod protocol;
pub mod state;
#[cfg(feature = "web")]
pub mod web;
