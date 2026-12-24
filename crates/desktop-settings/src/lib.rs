//! Retained Settings surfaces and platform preference adapters.
#[macro_use]
extern crate rust_i18n;
rust_i18n::i18n!("locales", fallback = "en");
mod account;
mod binding;
mod buttons;
mod links;
mod model_selector;
mod one_time_code;
mod platform;
mod profile_presentation;
mod progress;
mod screen;
mod self_improvement_status;
mod sidebar;
mod view;
pub use platform::{
    SettingsAvatarPort, SettingsPhotoError, SettingsPhotoPort, SettingsPhotoSelection,
    SettingsPlatform,
};
pub use screen::{SettingsConfig, SettingsView};
mod actions;
mod assets;
mod device_activation_form;
mod file_openers;

mod file_opener_types;
mod preferences_types;
pub use file_opener_types::FileOpenerId;
pub use preferences_types::{AppLanguagePreference, WindowThemePreference};

pub use model_selector::{SharedModelSelectorOptions, open_shared_model_selector};
