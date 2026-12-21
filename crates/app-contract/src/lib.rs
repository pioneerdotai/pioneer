//! Manifest, package layout and runtime member digest shared by App consumers.
pub mod archive;
pub mod components;
mod json;
mod manifest;
pub mod metadata;
pub mod resources;
pub mod runtime;
mod selection;

pub use manifest::path as canonical_package_path;
pub use manifest::{AppManifest, AppPresentation, ManifestError, canonical_app_locale};
pub use selection::{EntryKind, SelectionKind, SelectionPlan};
#[cfg(feature = "tree-digest")]
pub mod digest;
