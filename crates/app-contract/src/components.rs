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
