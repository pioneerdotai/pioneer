//! Shared App component accounting for a selected package tree.
use crate::EntryKind;

pub const MAX_COMPONENTS: usize = 256;

/// Return a candidate even when its SKILL.md is a directory. Interpreting
/// malformed entries is the loader's responsibility after charging the slot.
pub fn skill_member<'a>(
    skills_prefix: &str,
    key: &'a str,
    kind: EntryKind,
    contains: impl FnOnce(&str) -> bool,
) -> Option<(&'a str, String)> {
    if kind != EntryKind::Directory {
        return None;
    }
    let name = key
        .strip_prefix(skills_prefix)
        .filter(|name| !name.contains('/'))?;
    let document = format!("{key}/SKILL.md");
    contains(&document).then_some((name, document))
}

pub fn remaining_slots(limit: usize, skills: usize) -> Option<usize> {
    limit.min(MAX_COMPONENTS).checked_sub(skills)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpDocumentError {
    InvalidDocument,
    ComponentLimit,
}

/// Parse all JSON strings and count the effective server map (last value wins
/// for duplicate keys, as in the native MCP parser).
pub fn parse_mcp_document(
    bytes: &[u8],
    max_servers: usize,
) -> Result<(serde_json::Value, usize), McpDocumentError> {
    let text = std::str::from_utf8(bytes).map_err(|_| McpDocumentError::InvalidDocument)?;
    let document: serde_json::Value =
        serde_json::from_str(text).map_err(|_| McpDocumentError::InvalidDocument)?;
    let count = document
        .get("mcpServers")
        .and_then(serde_json::Value::as_object)
        .ok_or(McpDocumentError::InvalidDocument)?
        .len();
    if count > max_servers {
        return Err(McpDocumentError::ComponentLimit);
    }
    Ok((document, count))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_counts_effective_keys_and_validates_every_string() {
        let duplicate = br#"{"mcpServers":{"one":3,"one":{}}}"#;
        assert_eq!(parse_mcp_document(duplicate, 1).unwrap().1, 1);
        assert!(matches!(
            parse_mcp_document(duplicate, 0),
            Err(McpDocumentError::ComponentLimit)
        ));
        for invalid in [
            br#"{"mcpServers":{"one":{"value":"\uD800"}}}"#.as_slice(),
            b"{\"mcpServers\":{\"one\":{\"value\":\"\xff\"}}}".as_slice(),
        ] {
            assert!(matches!(
                parse_mcp_document(invalid, 256),
                Err(McpDocumentError::InvalidDocument)
            ));
        }
    }
}
