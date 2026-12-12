/// SHA-256 revision of the canonical Pioneer Agent avatar served by Gateway.
///
/// The revision is part of the authenticated immutable-storage contract shared
/// by Gateway and native clients. Changing the asset requires changing this
/// value in the same release.
pub const PIONEER_AGENT_AVATAR_REVISION: &str =
    "af2381c7a1e995929e5d1535db5753c97859e393d21e7c660cea5a5b1fbb3f2f";

/// SHA-256 revision of the canonical Codex CLI Agent avatar served by Gateway.
pub const CODEX_AGENT_AVATAR_REVISION: &str =
    "02112fc2b69eaccf74ee92f614450f9f82ca7f7d38326660f56748e410080dea";

/// SHA-256 revision of the canonical Claude CLI Agent avatar served by Gateway.
pub const CLAUDE_AGENT_AVATAR_REVISION: &str =
    "84646b62063741db93e9f1bd8fd80520f8439d41a3e2e8c6a08b83469f8f16ff";

/// SHA-256 revision of the OpenCode avatar for a light appearance.
pub const OPENCODE_AGENT_AVATAR_LIGHT_REVISION: &str =
    "bffac789518813b5862f9d0f4c239c4fdb6dd8c4027911a1d9e0c82211aa06a1";

/// SHA-256 revision of the OpenCode avatar for a dark appearance.
pub const OPENCODE_AGENT_AVATAR_DARK_REVISION: &str =
    "6fbba60dcebe87c2e0f6ff0e3634fdb918c892e9c989f0d72cff6bb806f3ef4b";

pub const ANTIGRAVITY_AGENT_AVATAR_REVISION: &str =
    "48541372e0226db0a9fe59c0276de3636e265c53d3a431cb804fc73327c6fc3a";
pub const GROK_AGENT_AVATAR_LIGHT_REVISION: &str =
    "420fa8b0d4db08beef0af5e2c2bc924d90a80753798dec633ec9cb12ef8aeac2";
pub const GROK_AGENT_AVATAR_DARK_REVISION: &str =
    "6228e5eff6f36e5043f369c7d9c1650b5c07df4924e0842c15ad36dca493e9cd";
pub const CURSOR_AGENT_AVATAR_LIGHT_REVISION: &str =
    "46ea4904d04a259ee27a58bef0ecf166dd8d86506f4cc4921ae196f0171c2534";
pub const CURSOR_AGENT_AVATAR_DARK_REVISION: &str =
    "9bf05b91a51d8d929c1849d45420ae2c39dd6ba4666e826cc86913de5cc6891d";

impl crate::AcpAgent {
    pub fn avatar_revision(self, dark: bool) -> &'static str {
        match self {
            Self::ANTIGRAVITY => ANTIGRAVITY_AGENT_AVATAR_REVISION,
            Self::GROK if dark => GROK_AGENT_AVATAR_DARK_REVISION,
            Self::GROK => GROK_AGENT_AVATAR_LIGHT_REVISION,
            Self::CURSOR if dark => CURSOR_AGENT_AVATAR_DARK_REVISION,
            Self::CURSOR => CURSOR_AGENT_AVATAR_LIGHT_REVISION,
            _ => self
                .registry_avatar_revision(dark)
                .unwrap_or(PIONEER_AGENT_AVATAR_REVISION),
        }
    }
}

impl crate::RuntimeSummary {
    pub fn avatar_revision(&self, dark: bool) -> &'static str {
        if self.kind == crate::CLIAgentRuntimeKind::Acp
            && let Some(agent) =
                crate::AcpAgent::for_instance(&self.runtime_id, self.binary_path.as_deref())
        {
            return agent.avatar_revision(dark);
        }
        cli_runtime_avatar_revision(self.kind, dark)
    }
}

impl crate::TurnAuthorSnapshot {
    pub fn cli_avatar_revision(&self, dark: bool) -> Option<&'static str> {
        let kind = self.cli_runtime_kind?;
        if kind == crate::CLIAgentRuntimeKind::Acp
            && let Some(agent) = crate::AcpAgent::all()
                .find(|agent| Some(agent.avatar_revision(false)) == self.avatar_revision.as_deref())
        {
            return Some(agent.avatar_revision(dark));
        }
        Some(cli_runtime_avatar_revision(kind, dark))
    }
}

/// Selects the built-in CLI agent artwork for an appearance.
pub fn cli_runtime_avatar_revision(kind: crate::CLIAgentRuntimeKind, dark: bool) -> &'static str {
    use crate::CLIAgentRuntimeKind;

    match kind {
        CLIAgentRuntimeKind::Codex => CODEX_AGENT_AVATAR_REVISION,
        CLIAgentRuntimeKind::Claude => CLAUDE_AGENT_AVATAR_REVISION,
        CLIAgentRuntimeKind::OpenCode if dark => OPENCODE_AGENT_AVATAR_DARK_REVISION,
        CLIAgentRuntimeKind::OpenCode => OPENCODE_AGENT_AVATAR_LIGHT_REVISION,
        CLIAgentRuntimeKind::Acp => PIONEER_AGENT_AVATAR_REVISION,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AcpAgent, CLIAgentRuntimeKind, PersistedActorRef, TurnAuthorSnapshot};

    #[test]
    fn acp_author_artwork_uses_the_snapshot_revision_in_both_themes() {
        let mut author = TurnAuthorSnapshot {
            actor: PersistedActorRef::System,
            display_name: "Renamed runtime".into(),
            nickname: "custom".into(),
            cli_runtime_kind: Some(CLIAgentRuntimeKind::Acp),
            avatar_revision: None,
            agent: None,
        };
        assert_eq!(
            author.cli_avatar_revision(true),
            Some(PIONEER_AGENT_AVATAR_REVISION)
        );
        for (agent, light, dark) in [
            (
                AcpAgent::CURSOR,
                CURSOR_AGENT_AVATAR_LIGHT_REVISION,
                CURSOR_AGENT_AVATAR_DARK_REVISION,
            ),
            (
                AcpAgent::GROK,
                GROK_AGENT_AVATAR_LIGHT_REVISION,
                GROK_AGENT_AVATAR_DARK_REVISION,
            ),
            (
                AcpAgent::ANTIGRAVITY,
                ANTIGRAVITY_AGENT_AVATAR_REVISION,
                ANTIGRAVITY_AGENT_AVATAR_REVISION,
            ),
        ] {
            author.avatar_revision = Some(agent.avatar_revision(false).into());
            assert_eq!(author.cli_avatar_revision(false), Some(light));
            assert_eq!(author.cli_avatar_revision(true), Some(dark));
        }
    }
}
