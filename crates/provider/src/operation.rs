//! Typed result for immediate or provider-hosted operations. Handles must
//! contain public job identifiers only. Never persist URLs or credentials.
use anyhow::Result;

pub enum GenerationResult<T> {
    Completed(T),
    Pending(ProviderOperationHandle),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderOperationHandle {
    id: String,
    pub retry_after: std::time::Duration,
    pub progress_percent: Option<u8>,
}

impl ProviderOperationHandle {
    pub fn new(id: &str) -> Result<Self> {
        let id = crate::usage::native_id(Some(id))
            .ok_or_else(|| anyhow::anyhow!("Invalid provider operation identifier"))?;
        Ok(Self {
            id,
            retry_after: std::time::Duration::from_secs(2),
            progress_percent: None,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handles_are_ids_not_download_locations() {
        assert!(ProviderOperationHandle::new("gen-123").is_ok());
        assert!(ProviderOperationHandle::new("https://provider/asset?token=secret").is_err());
        assert!(ProviderOperationHandle::new("").is_err());
    }
}
