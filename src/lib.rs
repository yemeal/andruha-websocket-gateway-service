//! WebSocket gateway application composition and runtime.

mod application;
mod bootstrap;
mod core;
mod domain;
mod entrypoints;
mod infrastructure;

pub use bootstrap::{Application, HandshakePolicy, run};

pub type ServiceError = Box<dyn std::error::Error + Send + Sync>;
