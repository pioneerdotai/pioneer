//! Workspace state and actions.

pub mod actions;
pub mod bootstrap;
pub mod selectors;

pub mod catalog;
pub mod directory;
pub mod projection;
pub mod thread_sections;

pub mod commands;

pub(crate) mod controller;
pub(crate) mod push;

pub mod intents;
pub use pioneer_protocol::{
    MAX_RECENT_WINDOW_HOURS, Thread, ThreadAgentsDocSummary, ThreadFolder, ThreadPlacement,
    Workspace, WorkspaceRecentWindowUpdate,
};
