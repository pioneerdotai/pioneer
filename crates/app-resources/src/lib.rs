//! Coordinates managed resources under the Gateway's existing package and
//! execution admissions. No package records, RPCs or sandbox APIs cross this boundary.
mod credentials;
mod identity;
mod inventory;
mod lifecycle;
mod manager;
mod recovery;
mod usage;

pub use credentials::{Access, KiviAccess, Lease, PostgresAccess};
pub use identity::Installation;
pub use manager::Manager;
pub use usage::Usage;

#[cfg(test)]
mod tests;
