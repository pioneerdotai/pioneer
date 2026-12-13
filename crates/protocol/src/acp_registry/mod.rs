//! Reviewed ACP Registry snapshot plus local stdio launch contracts.
//! No network, installer or filesystem access is needed to enumerate agents.

use crate::{CLIAgentRuntimeKind, GatewayCliRuntimeInstanceSettings};
use serde::Deserialize;
use std::num::NonZeroU32;
use std::sync::LazyLock;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistryRecord<'a> {
    id: &'a str,
    version: &'a str,
    name: &'a str,
    #[serde(borrow)]
    args: Vec<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AvatarRevisions<'a> {
    light: &'a str,
    dark: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry<'a> {
    id: &'a str,
    /// First Pioneer catalog version to offer this profile. Zero is reserved
    /// for settings that predate the registry.
    introduced_in: NonZeroU32,
    binary: &'a str,
    #[serde(borrow)]
    avatar: Option<AvatarRevisions<'a>>,
    #[serde(default, borrow)]
    aliases: Vec<&'a str>,
    name: Option<&'a str>,
    home: Option<&'a str>,
    profile: Option<&'a str>,
    #[serde(default, borrow)]
    profile_files: Vec<&'a str>,
    #[serde(borrow)]
    args: Option<Vec<&'a str>>,
    #[serde(borrow)]
    registry: Option<RegistryRecord<'a>>,
}

static ENTRIES: LazyLock<Vec<Entry<'static>>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("agents.json")).expect("invalid bundled ACP registry")
});

/// Stable Pioneer identity. Registry package IDs and executable names can differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AcpAgent(&'static str);

impl AcpAgent {
    // Only agents with existing protocol extensions need named constants.
    pub const ANTIGRAVITY: Self = Self("antigravity");
    pub const GROK: Self = Self("grok");
    pub const CURSOR: Self = Self("cursor");

    pub fn all() -> impl ExactSizeIterator<Item = Self> {
        ENTRIES.iter().map(|entry| Self(entry.id))
    }

    pub fn catalog_version() -> u32 {
        ENTRIES
            .iter()
            .map(|entry| entry.introduced_in.get())
            .max()
            .unwrap_or(0)
    }

    /// Only offer agents that weren't in the user's last saved catalog.
    pub fn added_since(version: u32) -> impl Iterator<Item = Self> {
        Self::additions(&ENTRIES, version)
    }

    fn additions<'a>(
        entries: &'a [Entry<'static>],
        version: u32,
    ) -> impl Iterator<Item = Self> + 'a {
        entries
            .iter()
            .filter(move |entry| entry.introduced_in.get() > version)
            .map(|entry| Self(entry.id))
    }

    fn entry(self) -> &'static Entry<'static> {
        ENTRIES
            .iter()
            .find(|row| row.id == self.0)
            .expect("unknown ACP agent")
    }

    pub fn from_executable(path: &str) -> Option<Self> {
        let name = path.rsplit(['/', '\\']).next()?;
        let name = [".exe", ".cmd", ".bat"]
            .iter()
            .find_map(|ext| name.strip_suffix(*ext))
            .unwrap_or(name);
        ENTRIES
            .iter()
            .find(|row| row.binary == name || row.aliases.contains(&name))
            .map(|row| Self(row.id))
    }

    pub fn for_instance(id: &str, binary: Option<&str>) -> Option<Self> {
        match binary {
            Some(path) => Self::from_executable(path),
            None => Self::all().find(|agent| agent.id() == id),
        }
    }

    pub const fn id(self) -> &'static str {
        self.0
    }

    pub fn registry_release(self) -> Option<(&'static str, &'static str)> {
        self.entry()
            .registry
            .as_ref()
            .map(|record| (record.id, record.version))
    }

    pub(crate) fn registry_avatar_revision(self, dark: bool) -> Option<&'static str> {
        let avatar = self.entry().avatar.as_ref()?;
        Some(if dark {
            avatar.dark.unwrap_or(avatar.light)
        } else {
            avatar.light
        })
    }

    pub fn display_name(self) -> &'static str {
        let row = self.entry();
        row.name
            .or_else(|| row.registry.as_ref().map(|record| record.name))
            .expect("ACP entry needs a name")
    }

    pub fn binary(self) -> &'static str {
        self.entry().binary
    }

    pub fn executables(self) -> impl Iterator<Item = &'static str> {
        let row = self.entry();
        std::iter::once(row.binary).chain(row.aliases.iter().copied())
    }

    pub fn arguments(self) -> &'static [&'static str] {
        let row = self.entry();
        row.args
            .as_deref()
            .or_else(|| row.registry.as_ref().map(|record| record.args.as_slice()))
            .expect("ACP entry needs launch arguments")
    }

    /// Relative paths for metadata-only invalidation of the model cache.
    pub fn profile_files(self) -> &'static [&'static str] {
        &self.entry().profile_files
    }

    /// Agents without a dedicated profile variable use the normal OS home.
    pub fn profile_variable(self) -> Option<&'static str> {
        self.entry().profile
    }
    pub fn default_home(self) -> &'static str {
        self.entry().home.unwrap_or("~")
    }

    pub fn settings(self) -> GatewayCliRuntimeInstanceSettings {
        GatewayCliRuntimeInstanceSettings {
            enabled_automatically: true,
            compaction_model: None,
            id: self.id().into(),
            nickname: self.id().into(),
            display_name: self.display_name().into(),
            kind: CLIAgentRuntimeKind::Acp,
            enabled: false,
            binary_path: self.binary().into(),
            home_path: self.default_home().into(),
            shadow_home_path: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn catalog_upgrades_only_offer_new_agents_even_when_skipping_releases() {
        let entries: Vec<Entry<'static>> = serde_json::from_str(
            r#"[
            {"id":"cursor","binary":"cursor-agent","introduced_in":3},
            {"id":"grok","binary":"grok","introduced_in":1},
            {"id":"antigravity","binary":"agy","introduced_in":2}
        ]"#,
        )
        .unwrap();
        let additions = |version| AcpAgent::additions(&entries, version).collect::<Vec<_>>();
        assert_eq!(additions(1), [AcpAgent::CURSOR, AcpAgent::ANTIGRAVITY]);
        assert_eq!(additions(2), [AcpAgent::CURSOR]);
        assert!(additions(3).is_empty());
        assert!(AcpAgent::added_since(0).eq(AcpAgent::all()));
        assert!(
            AcpAgent::added_since(AcpAgent::catalog_version())
                .next()
                .is_none()
        );
    }

    #[test]
    fn registry_preserves_runtime_identity_and_resolves_unambiguous_commands() {
        let mut ids = HashSet::new();
        let mut names = HashSet::new();
        let mut commands = HashSet::new();
        let mut releases = HashSet::new();
        for agent in AcpAgent::all() {
            let row = agent.settings();
            assert!(ids.insert(row.id.clone()));
            assert!(names.insert(row.display_name.to_ascii_lowercase()));
            assert!(crate::AgentNicknameKey::new(row.nickname).is_ok());
            assert!(row.enabled_automatically);
            assert_eq!(AcpAgent::for_instance(&row.id, None), Some(agent));
            assert_eq!(
                agent.profile_variable().is_some(),
                agent.default_home() != "~"
            );
            if let Some((id, version)) = agent.registry_release() {
                assert!(releases.insert(id) && !version.is_empty());
            }
            for binary in agent.executables() {
                assert!(commands.insert(binary));
                assert!(!matches!(binary, "cmd" | "npx" | "uvx" | "sh"));
                assert_eq!(
                    AcpAgent::from_executable(&format!("/bin/{binary}")),
                    Some(agent)
                );
                assert_eq!(
                    AcpAgent::from_executable(&format!(r"C:\bin\{binary}.exe")),
                    Some(agent)
                );
            }
            assert!(agent.arguments().iter().all(|arg| !arg.contains('\0')));
        }
        assert!(AcpAgent::from_executable("cmd.exe").is_none());
        assert!(AcpAgent::for_instance("cursor", Some("/bin/unknown")).is_none());
    }

    #[test]
    fn launch_specs_cover_the_initial_registry_and_local_agents() {
        for (command, args) in [
            ("agy", "acp"),
            ("grok", "agent --no-leader stdio"),
            ("cursor-agent", "acp"),
            ("gemini", "--acp"),
            ("copilot", "--acp"),
            ("kimi", "acp"),
            ("kiro-cli", "acp"),
            ("qwen", "--acp"),
            ("droid", "exec --output-format acp"),
            ("hermes", "acp"),
            ("goose", "acp"),
            ("vibe-acp", ""),
            ("dsh", "--profile acp"),
            ("kilo", "acp"),
            ("muse", "acp"),
            ("mcode", "acp"),
            ("mimo", "acp"),
            ("qodercli", "--acp"),
            ("command-code", "acp"),
            ("omp", "acp"),
            ("prime-agent", "--mode acp"),
            ("devin", "acp"),
            ("auggie", "--acp"),
            ("cline", "--acp"),
            ("codebuddy", "--acp"),
            ("traecli", "acp serve"),
            ("autohand", "--acp"),
            ("jcode", "acp"),
            ("reasonix", "acp"),
            ("fx", "acp"),
            ("openclaw", "acp"),
        ] {
            let agent = AcpAgent::from_executable(command).expect(command);
            assert_eq!(agent.arguments().join(" "), args, "{command}");
        }
    }
}
