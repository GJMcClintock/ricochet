//! Ricochet core: the open-source sync engine, connectors, mapping, notifications, and config
//! apply planner. The self-hosted control plane lives in the sibling `ricochet` crate; the
//! hosted/paid companion depends on this crate from a separate private repository.

pub mod apply;
pub mod config;
pub mod connectors;
pub mod engine;
pub mod mapping;
pub mod models;
pub mod notifications;
pub mod schedule;
