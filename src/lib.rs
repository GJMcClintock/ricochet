//! Ricochet self-hosted application: API, UI assets, auth/workspaces, scheduler, and demo lab.
//! The reusable engine, connectors, mapping, notifications, and config-apply planner live in the
//! open-source `ricochet-core` crate and are re-exported here for compatibility.

pub mod api;
pub mod auth;
pub mod config;
pub mod db;
pub mod demo;
pub mod scheduler;
pub mod state;

pub use ricochet_core::{apply, connectors, engine, mapping, models, notifications, schedule};
