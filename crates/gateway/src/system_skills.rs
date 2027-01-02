use anyhow::{Context, Result, bail};
use pioneer_protocol::SkillId;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

struct BundledSystemSkillFile {
    relative_path: &'static str,
    bytes: &'static [u8],
    unix_mode: u32,
}

struct BundledSystemSkillRecord {
    skill_id: &'static str,
    owner: &'static str,
    slug: &'static str,
    resource_path: &'static str,
    files: &'static [BundledSystemSkillFile],
}

include!(concat!(env!("OUT_DIR"), "/bundled_system_skills.rs"));

/// Only immutable release Markdown can be read remotely. No user path is
/// joined to a filesystem root and no installation files are consulted.
pub(crate) fn apps_reference_pages() -> impl Iterator<Item = (&'static str, &'static str)> {
    BUNDLED_SYSTEM_SKILLS
        .iter()
        .filter(|skill| skill.skill_id == crate::message::apps::tools::SKILL_ID)
        .flat_map(|skill| skill.files)
        .filter_map(|file| {
            let path = file
                .relative_path
                .strip_prefix("references/v1/")?
                .strip_suffix(".md")?;
            let name = path.strip_prefix("guides/").unwrap_or(path);
            if name.contains('/') {
                return None;
            }
            Some((name, std::str::from_utf8(file.bytes).ok()?))
        })
}

pub(crate) fn bundled_system_skill_catalog_entries(
    materialized_root: &Path,
) -> Result<Vec<pioneer_skills::BundledSkillCatalogEntry>> {
    BUNDLED_SYSTEM_SKILLS
        .iter()
        .map(|entry| {
            let skill_id = SkillId::new(entry.skill_id).map_err(anyhow::Error::new)?;
            Ok(pioneer_skills::BundledSkillCatalogEntry {
                bind_manifest_version: entry.skill_id == crate::message::apps::tools::SKILL_ID,
                skill_id,
                owner: Some(entry.owner.to_owned()),
                slug: entry.slug.to_owned(),
                source_root: materialized_root.to_path_buf(),
                install_path: materialized_root.join(entry.skill_id).join(entry.slug),
            })
        })
        .collect()
}

pub(crate) fn materialize_bundled_system_skill_roots(runtime_home: &Path) -> Result<Vec<String>> {
    if BUNDLED_SYSTEM_SKILLS.is_empty() {
        return Ok(Vec::new());
    }

    let base = runtime_home.join("skills").join("system");
    let bundle_hash = bundled_system_skills_hash();
    let root = base.join(bundle_hash.as_str());

    if root.exists() && validate_bundle_root(root.as_path()) {
        cleanup_old_bundle_roots(base.as_path(), bundle_hash.as_str());
        return Ok(vec![root.display().to_string()]);
    }

    if root.exists() {
        remove_path(root.as_path()).with_context(|| {
            format!(
                "failed to remove invalid bundled system skills root {}",
                root.display()
            )
        })?;
    }

    fs::create_dir_all(base.as_path()).with_context(|| {
        format!(
            "failed to create bundled system skills base {}",
            base.display()
        )
    })?;

    let staging = base.join(format!(
        ".staging-{bundle_hash}-{}",
        materialization_unique_suffix()
    ));
    if staging.exists() {
        remove_path(staging.as_path()).with_context(|| {
            format!(
                "failed to remove stale bundled system skills staging directory {}",
                staging.display()
            )
        })?;
    }

    materialize_bundle_root(staging.as_path()).with_context(|| {
        format!(
            "failed to materialize bundled system skills into {}",
            staging.display()
        )
    })?;

    if !validate_bundle_root(staging.as_path()) {
        let _ = remove_path(staging.as_path());
        bail!("materialized bundled system skills failed validation");
    }

    match fs::rename(staging.as_path(), root.as_path()) {
        Ok(_) => {}
        Err(error) if root.exists() && validate_bundle_root(root.as_path()) => {
            let _ = remove_path(staging.as_path());
            tracing::warn!(
                error = %format!("{error:#}"),
                root = %root.display(),
                "bundled system skills root was created concurrently"
            );
        }
        Err(error) => {
            let _ = remove_path(staging.as_path());
            return Err(error).with_context(|| {
                format!(
                    "failed to publish bundled system skills root {}",
                    root.display()
                )
            });
        }
    }

    cleanup_old_bundle_roots(base.as_path(), bundle_hash.as_str());
    Ok(vec![root.display().to_string()])
}

fn bundled_system_skills_hash() -> String {
    bundled_system_skills_hash_with_manifest(BUNDLED_SKILLS_MANIFEST_BYTES)
}

fn bundled_system_skills_hash_with_manifest(manifest_bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(manifest_bytes);
    hasher.update([0]);
    for skill in BUNDLED_SYSTEM_SKILLS {
        hasher.update(skill.skill_id.as_bytes());
        hasher.update([0]);
        hasher.update(skill.owner.as_bytes());
        hasher.update([0]);
        hasher.update(skill.slug.as_bytes());
        hasher.update([0]);
        hasher.update(skill.resource_path.as_bytes());
        hasher.update([0]);
        for file in skill.files {
            hasher.update(file.relative_path.as_bytes());
            hasher.update([0]);
            hasher.update(file.bytes);
            hasher.update([0]);
        }
    }
    hex::encode(hasher.finalize())
}

fn materialize_bundle_root(root: &Path) -> Result<()> {
    for skill in BUNDLED_SYSTEM_SKILLS {
        let package_root = root.join(skill.skill_id).join(skill.slug);
        for file in skill.files {
            let target = package_root.join(file.relative_path);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)
                    .with_context(|| format!("failed to create directory {}", parent.display()))?;
            }
            fs::write(target.as_path(), file.bytes)
                .with_context(|| format!("failed to write {}", target.display()))?;
            set_file_mode(target.as_path(), file.unix_mode)
                .with_context(|| format!("failed to set permissions for {}", target.display()))?;
        }
    }
    Ok(())
}

fn validate_bundle_root(root: &Path) -> bool {
    if !root.is_dir() {
        return false;
    }

    BUNDLED_SYSTEM_SKILLS.iter().all(|skill| {
        skill.files.iter().all(|file| {
            let path = root
                .join(skill.skill_id)
                .join(skill.slug)
                .join(file.relative_path);
            let bytes_match = match fs::read(path.as_path()) {
                Ok(bytes) => bytes == file.bytes,
                Err(_) => return false,
            };
            bytes_match && file_mode_matches(path.as_path(), file.unix_mode)
        })
    })
}

#[cfg(unix)]
fn set_file_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o777))
}

#[cfg(not(unix))]
fn set_file_mode(_path: &Path, _mode: u32) -> std::io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn file_mode_matches(path: &Path, expected_mode: u32) -> bool {
    use std::os::unix::fs::PermissionsExt;

    fs::metadata(path)
        .map(|metadata| metadata.permissions().mode() & 0o777 == expected_mode & 0o777)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn file_mode_matches(_path: &Path, _expected_mode: u32) -> bool {
    true
}

fn cleanup_old_bundle_roots(base: &Path, active_hash: &str) {
    let Ok(entries) = fs::read_dir(base) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }

        let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        if name == active_hash {
            continue;
        }
        if !is_bundle_hash_dir_name(name) && !is_bundle_staging_dir_name(name) {
            continue;
        }

        if let Err(error) = fs::remove_dir_all(path.as_path()) {
            tracing::warn!(
                error = %format!("{error:#}"),
                path = %path.display(),
                "failed to clean up old bundled system skills root"
            );
        }
    }
}

fn remove_path(path: &Path) -> std::io::Result<()> {
    if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

fn materialization_unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("{}-{nanos}", std::process::id())
}

fn is_bundle_hash_dir_name(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn is_bundle_staging_dir_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix(".staging-") else {
        return false;
    };
    let Some((hash, suffix)) = rest.split_once('-') else {
        return false;
    };
    !suffix.is_empty() && is_bundle_hash_dir_name(hash)
}

#[cfg(test)]
mod tests {
    use super::{
        BUNDLED_SKILLS_MANIFEST_BYTES, BUNDLED_SYSTEM_SKILLS, bundled_system_skill_catalog_entries,
        bundled_system_skills_hash, bundled_system_skills_hash_with_manifest,
        is_bundle_hash_dir_name, is_bundle_staging_dir_name,
        materialize_bundled_system_skill_roots,
    };
    use pioneer_protocol::CLIAgentRuntimeKind;
    use pioneer_skills::{
        ResolvedSkill, SkillCatalogLoadParams, SkillImplicitInvocationPolicy, SkillPromptBudget,
        SkillResolvedReason, SkillRuntimeBudget, SkillSourceKind, SkillTrustLevel,
        build_skill_prompt, build_skill_runtime_plan, load_catalog,
    };

    #[test]
    fn html_is_required_without_explicit_attachments_and_exposes_exact_asset_root() {
        let runtime_home = tempfile::tempdir().unwrap();
        let roots = materialize_bundled_system_skill_roots(runtime_home.path()).unwrap();
        let root = std::path::Path::new(&roots[0]);
        let catalog = load_catalog(&SkillCatalogLoadParams {
            installations: Vec::new(),
            bundled: bundled_system_skill_catalog_entries(root).unwrap(),
            max_file_bytes: 1024 * 1024,
        })
        .unwrap();
        let html = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "html")
            .unwrap();
        assert_eq!(
            html.policy_hints.implicit_invocation,
            pioneer_skills::SkillImplicitInvocationPolicy::Required
        );
        assert!(html.policy_hints.catalog_hidden);
        assert!(!html.runtime.disable_model_invocation);
        let resolution = pioneer_skills::resolve_skills(pioneer_skills::SkillResolutionInput {
            explicit_refs: &[],
            touched_paths: &[],
            catalog: &catalog,
            policy_set: &pioneer_skills::SkillPolicySet::default(),
            validation_policy: pioneer_skills::SkillValidationPolicy::default(),
            dependency_input: &pioneer_skills::DependencyCheckInput::baseline(),
        });
        let active = resolution
            .active
            .into_iter()
            .filter(|skill| skill.definition.identity.slug == "html")
            .collect::<Vec<_>>();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].reason, SkillResolvedReason::Implicit);
        let prompt = build_skill_prompt(
            &active,
            SkillPromptBudget {
                max_chars: 24000,
                compact_mode_threshold: 6,
                include_read_skill_hint: true,
            },
        );
        assert!(
            prompt
                .text
                .contains(&format!("skill:{}", html.identity.skill_id))
        );
        assert!(prompt.text.contains("pioneer/html"));
        assert!(
            std::path::Path::new(&html.identity.skill_dir)
                .join("references/theme-and-layout.md")
                .is_file()
        );
        assert!(crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&active).is_ok());
    }

    #[test]
    fn apps_reference_matches_this_gateway_and_the_reviewed_docs_snapshot() {
        use super::apps_reference_pages;
        use crate::message::apps::tools::{SKILL_ID, SKILL_VERSION};
        use sha2::{Digest, Sha256};
        use std::path::Path;
        let skill = BUNDLED_SYSTEM_SKILLS
            .iter()
            .find(|s| s.skill_id == SKILL_ID)
            .unwrap();
        let lock = skill
            .files
            .iter()
            .find(|f| f.relative_path == "references/v1/contract.json")
            .unwrap();
        let spec: serde_json::Value = serde_json::from_slice(lock.bytes).unwrap();
        assert_eq!(spec["gateway"], env!("CARGO_PKG_VERSION"));
        assert_eq!(spec["skill"], SKILL_VERSION);
        let topics: std::collections::BTreeMap<_, _> = apps_reference_pages().collect();
        assert_eq!(topics.len(), apps_reference_pages().count());
        let guides = spec["guides"].as_object().unwrap();
        assert_eq!(topics.len(), guides.len() + 4);
        for (source, digest) in guides {
            let topic = Path::new(source).file_stem().unwrap().to_str().unwrap();
            assert_eq!(
                digest.as_str().unwrap(),
                hex::encode(Sha256::digest(topics[topic].as_bytes()))
            );
            assert!(topics["index"].contains(&format!("guides/{topic}.md")));
        }
        assert!(topics["agent-development"].contains(env!("CARGO_PKG_VERSION")));
        assert!(topics["agent-development"].contains(SKILL_VERSION));
    }

    #[test]
    fn apps_is_visible_and_requires_selection_by_default() {
        let home = tempfile::tempdir().unwrap();
        let roots = materialize_bundled_system_skill_roots(home.path()).unwrap();
        let catalog = load_catalog(&SkillCatalogLoadParams {
            installations: Vec::new(),
            bundled: bundled_system_skill_catalog_entries(std::path::Path::new(&roots[0])).unwrap(),
            max_file_bytes: 1024 * 1024,
        })
        .unwrap();
        let apps = catalog
            .skills
            .iter()
            .find(|s| s.identity.slug == "apps")
            .unwrap();
        assert_eq!(
            apps.identity.skill_id.as_str(),
            crate::message::apps::tools::SKILL_ID
        );
        assert_eq!(
            apps.identity.version_hint.as_deref(),
            Some(crate::message::apps::tools::SKILL_VERSION)
        );
        assert!(apps.runtime.user_invocable && !apps.policy_hints.catalog_hidden);
        assert!(pioneer_skills::skill_implicit_invocation_editable(apps));
        assert!(!crate::cli_runtime::skills::cli_orchestration_skill(apps));
        for file in ["index", "package", "integration", "lifecycle"] {
            assert!(
                std::path::Path::new(&apps.identity.skill_dir)
                    .join(format!("references/v1/{file}.md"))
                    .is_file()
            );
        }
        let resolve = |explicit_refs: &[pioneer_skills::SkillExplicitRef]| {
            let resolution = pioneer_skills::resolve_skills(pioneer_skills::SkillResolutionInput {
                explicit_refs,
                touched_paths: &[],
                catalog: &catalog,
                policy_set: &pioneer_skills::SkillPolicySet::default(),
                validation_policy: pioneer_skills::SkillValidationPolicy::default(),
                dependency_input: &pioneer_skills::DependencyCheckInput::baseline(),
            });
            crate::cli_runtime::skills::cli_runtime_turn_skill_bindings(&resolution.active)
        };
        assert!(
            !resolve(&[])
                .iter()
                .any(|binding| binding.skill_id == apps.identity.skill_id)
        );
        let selected = resolve(&[pioneer_skills::SkillExplicitRef {
            skill_id: apps.identity.skill_id.clone(),
            label: None,
        }]);
        assert!(crate::message::apps::tools::selected(&selected));
    }

    #[test]
    fn materializes_bundled_system_skill_packages() {
        let runtime_home = tempfile::tempdir().expect("runtime home");
        let roots = materialize_bundled_system_skill_roots(runtime_home.path())
            .expect("materialize bundled system skills");

        assert_eq!(roots.len(), 1);
        let root = std::path::PathBuf::from(&roots[0]);
        let browser_id = "24ZiAJnkBQ3WtGYx7XGeh";
        let skill_file = root.join(browser_id).join("browser/SKILL.md");
        assert!(skill_file.is_file());
        assert!(
            std::fs::read_to_string(skill_file.as_path())
                .expect("read system skill")
                .contains("slug: browser")
        );

        let catalog = load_catalog(&SkillCatalogLoadParams {
            installations: Vec::new(),
            bundled: bundled_system_skill_catalog_entries(root.as_path())
                .expect("load bundled manifest entries"),
            max_file_bytes: 1024 * 1024,
        })
        .expect("load catalog");

        let browser = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "browser")
            .expect("bundled browser skill should load");
        assert!(matches!(
            browser.identity.source_kind,
            SkillSourceKind::System
        ));
        assert_eq!(browser.identity.owner.as_deref(), Some("pioneer"));

        let orchestrator = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "orchestrator")
            .expect("bundled orchestrator skill should load");
        assert_eq!(orchestrator.identity.source_kind, SkillSourceKind::System);
        assert_eq!(
            orchestrator.policy_hints.implicit_invocation,
            browser.policy_hints.implicit_invocation
        );
        assert!(pioneer_skills::skill_implicit_invocation_editable(
            orchestrator
        ));
        assert!(orchestrator.runtime.user_invocable);
        let defaults = pioneer_skills::effective_policy_for_skill(
            orchestrator,
            &pioneer_skills::SkillPolicySet::default(),
        );
        assert!(defaults.enabled);
        assert!(!defaults.allow_implicit_invocation);

        let expected_asset_root = root.join(browser_id).join("browser").display().to_string();
        assert_eq!(browser.identity.skill_dir, expected_asset_root);

        let active = vec![ResolvedSkill {
            skill_id: browser.identity.skill_id.clone(),
            slug: "pioneer/browser".to_owned(),
            reason: SkillResolvedReason::ExplicitCapability,
            definition: browser.clone(),
        }];
        assert!(
            crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(active.as_slice())
                .is_ok()
        );
        for runtime_kind in [
            CLIAgentRuntimeKind::Codex,
            CLIAgentRuntimeKind::Claude,
            CLIAgentRuntimeKind::OpenCode,
        ] {
            assert!(
                crate::cli_runtime::skills::ensure_cli_runtime_skill_invocation_eligible(
                    runtime_kind,
                    "runtime",
                    active.as_slice(),
                )
                .is_ok()
            );
        }
        let prompt = build_skill_prompt(
            active.as_slice(),
            SkillPromptBudget {
                max_chars: 4_000,
                compact_mode_threshold: 6,
                include_read_skill_hint: true,
            },
        );
        assert!(
            prompt.text.contains(
                format!(
                    "Exact skill reference for read_skill: `skill:{}`",
                    browser.identity.skill_id
                )
                .as_str()
            )
        );
        assert!(
            prompt
                .text
                .contains(format!("Skill asset root: `{expected_asset_root}`").as_str())
        );

        let runtime_plan = build_skill_runtime_plan(
            active.as_slice(),
            SkillRuntimeBudget {
                enable_dynamic_tools: false,
                max_dynamic_tools_per_skill: 16,
                allow_shell_tools: false,
                allow_http_tools: false,
                allow_function_proxy_tools: false,
                allow_untrusted_install: false,
                min_trust_for_shell_tools: SkillTrustLevel::Verified,
                min_trust_for_http_tools: SkillTrustLevel::Community,
                min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
            },
        );
        assert_eq!(
            runtime_plan
                .read_skill_index
                .get(format!("skill:{}", browser.identity.skill_id).as_str())
                .expect("system browser read_skill entry")
                .source
                .package_asset_root(),
            Some(expected_asset_root.as_str())
        );

        let subagents = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "subagents")
            .expect("bundled subagents skill should load");
        assert!(matches!(
            subagents.identity.source_kind,
            SkillSourceKind::System
        ));
        assert_eq!(subagents.identity.owner.as_deref(), Some("pioneer"));
        assert_eq!(
            subagents.policy_hints.implicit_invocation,
            SkillImplicitInvocationPolicy::Required
        );
        assert!(subagents.policy_hints.catalog_hidden);
        let required = [ResolvedSkill {
            skill_id: subagents.identity.skill_id.clone(),
            slug: "pioneer/subagents".to_owned(),
            reason: SkillResolvedReason::ExplicitCapability,
            definition: subagents.clone(),
        }];
        assert!(
            crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&required).is_ok()
        );

        let expected_subagents_asset_root = root
            .join("7Ejrf61g4oqigkv3LMNE9")
            .join("subagents")
            .display()
            .to_string();
        let subagents_active = vec![ResolvedSkill {
            skill_id: subagents.identity.skill_id.clone(),
            slug: "pioneer/subagents".to_owned(),
            reason: SkillResolvedReason::Implicit,
            definition: subagents.clone(),
        }];
        let subagents_prompt = build_skill_prompt(
            subagents_active.as_slice(),
            SkillPromptBudget {
                max_chars: 4_000,
                compact_mode_threshold: 6,
                include_read_skill_hint: true,
            },
        );
        assert!(
            subagents_prompt
                .text
                .contains("[Internal Skill References]")
        );
        assert!(
            subagents_prompt
                .text
                .contains(format!("skill:{}", subagents.identity.skill_id).as_str())
        );
        assert!(!subagents_prompt.text.contains("Use when:"));

        let subagents_runtime_plan = build_skill_runtime_plan(
            subagents_active.as_slice(),
            SkillRuntimeBudget {
                enable_dynamic_tools: false,
                max_dynamic_tools_per_skill: 16,
                allow_shell_tools: false,
                allow_http_tools: false,
                allow_function_proxy_tools: false,
                allow_untrusted_install: false,
                min_trust_for_shell_tools: SkillTrustLevel::Verified,
                min_trust_for_http_tools: SkillTrustLevel::Community,
                min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
            },
        );
        assert_eq!(
            subagents_runtime_plan
                .read_skill_index
                .get(format!("skill:{}", subagents.identity.skill_id).as_str())
                .expect("system subagents read_skill entry")
                .source
                .package_asset_root(),
            Some(expected_subagents_asset_root.as_str())
        );

        let tasks = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "tasks")
            .expect("bundled tasks skill should load");
        assert!(matches!(
            tasks.identity.source_kind,
            SkillSourceKind::System
        ));
        assert_eq!(tasks.identity.owner.as_deref(), Some("pioneer"));
        assert_eq!(
            tasks.policy_hints.implicit_invocation,
            SkillImplicitInvocationPolicy::Required
        );
        assert!(tasks.policy_hints.catalog_hidden);

        let expected_tasks_asset_root = root
            .join("AzBYfaNgS6u1tiPaSlwnm")
            .join("tasks")
            .display()
            .to_string();
        let tasks_active = vec![ResolvedSkill {
            skill_id: tasks.identity.skill_id.clone(),
            slug: "pioneer/tasks".to_owned(),
            reason: SkillResolvedReason::Implicit,
            definition: tasks.clone(),
        }];
        assert!(
            crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&tasks_active).is_ok()
        );
        assert!(!pioneer_skills::skill_implicit_invocation_editable(tasks));
        assert!(!pioneer_skills::skill_implicit_invocation_editable(
            subagents
        ));
        let tasks_prompt = build_skill_prompt(
            tasks_active.as_slice(),
            SkillPromptBudget {
                max_chars: 4_000,
                compact_mode_threshold: 6,
                include_read_skill_hint: true,
            },
        );
        assert!(tasks_prompt.text.contains("[Internal Skill References]"));
        assert!(
            tasks_prompt
                .text
                .contains(format!("skill:{}", tasks.identity.skill_id).as_str())
        );
        assert!(!tasks_prompt.text.contains("Use when:"));

        let tasks_runtime_plan = build_skill_runtime_plan(
            tasks_active.as_slice(),
            SkillRuntimeBudget {
                enable_dynamic_tools: false,
                max_dynamic_tools_per_skill: 16,
                allow_shell_tools: false,
                allow_http_tools: false,
                allow_function_proxy_tools: false,
                allow_untrusted_install: false,
                min_trust_for_shell_tools: SkillTrustLevel::Verified,
                min_trust_for_http_tools: SkillTrustLevel::Community,
                min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
            },
        );
        assert_eq!(
            tasks_runtime_plan
                .read_skill_index
                .get(format!("skill:{}", tasks.identity.skill_id).as_str())
                .expect("system tasks read_skill entry")
                .source
                .package_asset_root(),
            Some(expected_tasks_asset_root.as_str())
        );

        let resolution = pioneer_skills::resolve_skills(pioneer_skills::SkillResolutionInput {
            explicit_refs: &[],
            touched_paths: &[],
            catalog: &catalog,
            policy_set: &pioneer_skills::SkillPolicySet::default(),
            validation_policy: pioneer_skills::SkillValidationPolicy::default(),
            dependency_input: &pioneer_skills::DependencyCheckInput::baseline(),
        });
        for (slug, id, references) in [
            (
                "threads",
                "Th7kE4qP9mNs2vX6aR8cZ",
                &["tool-schemas.md", "workflows.md", "troubleshooting.md"][..],
            ),
            (
                "workflows",
                "kcprPhkEf6KnCKygNQGBS",
                &[
                    "checkpoints.md",
                    "control-flow.md",
                    "history.md",
                    "iteration.md",
                    "launch.md",
                    "observation.md",
                    "questions-and-approvals.md",
                    "run-data.md",
                    "tool-schemas.md",
                    "tools-and-code.md",
                    "triggers.md",
                    "troubleshooting.md",
                ][..],
            ),
            ("secrets", "S3crEtS5qFk4Vr1Lh8ozN", &["requests.md"][..]),
        ] {
            let resolved = resolution
                .active
                .iter()
                .find(|skill| skill.definition.identity.slug == slug)
                .expect("bundled orchestration skill is available without explicit selection");
            assert_eq!(resolved.reason, SkillResolvedReason::Implicit);
            let guide = &resolved.definition;
            assert_eq!(guide.identity.skill_id.as_str(), id);
            assert_eq!(
                guide.policy_hints.implicit_invocation,
                SkillImplicitInvocationPolicy::Required
            );
            assert!(guide.policy_hints.catalog_hidden);
            assert!(!guide.runtime.disable_model_invocation);
            let active_guide = std::slice::from_ref(resolved);
            assert!(
                crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(active_guide)
                    .is_ok()
            );
            let prompt = build_skill_prompt(
                active_guide,
                SkillPromptBudget {
                    max_chars: 4_000,
                    compact_mode_threshold: 6,
                    include_read_skill_hint: true,
                },
            );
            assert!(
                prompt
                    .text
                    .lines()
                    .any(|line| line == format!("- pioneer/{slug}: `skill:{id}`"))
            );
            assert!(!prompt.text.contains("Use when:"));
            for reference in references {
                assert!(
                    std::path::Path::new(&guide.identity.skill_dir)
                        .join("references")
                        .join(reference)
                        .is_file()
                );
            }
            let plan = build_skill_runtime_plan(
                active_guide,
                SkillRuntimeBudget {
                    enable_dynamic_tools: false,
                    max_dynamic_tools_per_skill: 16,
                    allow_shell_tools: false,
                    allow_http_tools: false,
                    allow_function_proxy_tools: false,
                    allow_untrusted_install: false,
                    min_trust_for_shell_tools: SkillTrustLevel::Verified,
                    min_trust_for_http_tools: SkillTrustLevel::Community,
                    min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
                },
            );
            assert_eq!(
                plan.read_skill_index[format!("skill:{id}").as_str()]
                    .source
                    .package_asset_root(),
                Some(guide.identity.skill_dir.as_str())
            );
        }

        let memory = catalog
            .skills
            .iter()
            .find(|skill| skill.identity.slug == "memory")
            .expect("bundled memory skill should load");
        assert!(matches!(
            memory.identity.source_kind,
            SkillSourceKind::System
        ));
        assert_eq!(memory.identity.owner.as_deref(), Some("pioneer"));
        assert_eq!(
            memory.policy_hints.implicit_invocation,
            SkillImplicitInvocationPolicy::Required
        );
        assert!(memory.policy_hints.catalog_hidden);

        let expected_memory_asset_root = root
            .join("TYotuYDUMUbxl37lej8cv")
            .join("memory")
            .display()
            .to_string();
        let memory_active = vec![ResolvedSkill {
            skill_id: memory.identity.skill_id.clone(),
            slug: "pioneer/memory".to_owned(),
            reason: SkillResolvedReason::Implicit,
            definition: memory.clone(),
        }];
        assert!(
            crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&memory_active)
                .is_err()
        );
        // Export support is an explicit allowlist, not a change to Required.
        for skill in &catalog.skills {
            if skill.policy_hints.implicit_invocation == SkillImplicitInvocationPolicy::Required
                && !matches!(
                    skill.identity.slug.as_str(),
                    "tasks" | "subagents" | "html" | "threads" | "workflows" | "secrets" | "memory"
                )
            {
                let unsupported = [ResolvedSkill {
                    skill_id: skill.identity.skill_id.clone(),
                    slug: format!("pioneer/{}", skill.identity.slug),
                    reason: SkillResolvedReason::Implicit,
                    definition: skill.clone(),
                }];
                assert!(
                    crate::cli_runtime::skills::ensure_cli_runtime_skills_exportable(&unsupported)
                        .is_err()
                );
                assert!(!pioneer_skills::skill_implicit_invocation_editable(skill));
            }
        }
        let memory_prompt = build_skill_prompt(
            memory_active.as_slice(),
            SkillPromptBudget {
                max_chars: 4_000,
                compact_mode_threshold: 6,
                include_read_skill_hint: true,
            },
        );
        assert!(memory_prompt.text.contains("[Internal Skill References]"));
        assert!(
            memory_prompt
                .text
                .contains(format!("skill:{}", memory.identity.skill_id).as_str())
        );
        assert!(!memory_prompt.text.contains("Use when:"));

        let memory_runtime_plan = build_skill_runtime_plan(
            memory_active.as_slice(),
            SkillRuntimeBudget {
                enable_dynamic_tools: false,
                max_dynamic_tools_per_skill: 16,
                allow_shell_tools: false,
                allow_http_tools: false,
                allow_function_proxy_tools: false,
                allow_untrusted_install: false,
                min_trust_for_shell_tools: SkillTrustLevel::Verified,
                min_trust_for_http_tools: SkillTrustLevel::Community,
                min_trust_for_function_proxy_tools: SkillTrustLevel::Community,
            },
        );
        assert_eq!(
            memory_runtime_plan
                .read_skill_index
                .get(format!("skill:{}", memory.identity.skill_id).as_str())
                .expect("system memory read_skill entry")
                .source
                .package_asset_root(),
            Some(expected_memory_asset_root.as_str())
        );
    }

    #[test]
    fn materializes_all_regular_bundle_files() {
        let runtime_home = tempfile::tempdir().expect("runtime home");
        let roots = materialize_bundled_system_skill_roots(runtime_home.path())
            .expect("materialize bundled system skills");
        let root = std::path::PathBuf::from(&roots[0]);

        for skill in BUNDLED_SYSTEM_SKILLS {
            for file in skill.files {
                let path = root
                    .join(skill.skill_id)
                    .join(skill.slug)
                    .join(file.relative_path);
                assert!(path.is_file(), "{} should materialize", path.display());
                assert_eq!(
                    std::fs::read(path.as_path()).expect("read materialized file"),
                    file.bytes,
                    "{} should materialize exact bytes",
                    path.display()
                );
                assert!(
                    super::file_mode_matches(path.as_path(), file.unix_mode),
                    "{} should preserve mode",
                    path.display()
                );
            }
        }
        assert!(!root.join("bundled-system-skills.toml").exists());
    }

    #[test]
    fn bundled_manifest_drives_exact_stable_catalog_identity() {
        let expected = [
            ("ApPs4mQ8xN3bV7kL9sT2w", "pioneer", "apps", "pioneer/apps"),
            (
                "24ZiAJnkBQ3WtGYx7XGeh",
                "pioneer",
                "browser",
                "pioneer/browser",
            ),
            ("HtmL6PrEvIeWsPiOnEeR1", "pioneer", "html", "pioneer/html"),
            (
                "TYotuYDUMUbxl37lej8cv",
                "pioneer",
                "memory",
                "pioneer/memory",
            ),
            (
                "OrCh6mTk4Xq8Vp2Nz7LsQ",
                "pioneer",
                "orchestrator",
                "pioneer/orchestrator",
            ),
            (
                "6V8zjRNsuABtUUbHV6Gzo",
                "pioneer",
                "runtime-diagnostics",
                "pioneer/runtime-diagnostics",
            ),
            (
                "S3crEtS5qFk4Vr1Lh8ozN",
                "pioneer",
                "secrets",
                "pioneer/secrets",
            ),
            (
                "7Ejrf61g4oqigkv3LMNE9",
                "pioneer",
                "subagents",
                "pioneer/subagents",
            ),
            ("AzBYfaNgS6u1tiPaSlwnm", "pioneer", "tasks", "pioneer/tasks"),
            (
                "Th7kE4qP9mNs2vX6aR8cZ",
                "pioneer",
                "threads",
                "pioneer/threads",
            ),
            (
                "kcprPhkEf6KnCKygNQGBS",
                "pioneer",
                "workflows",
                "pioneer/workflows",
            ),
        ];
        let actual = BUNDLED_SYSTEM_SKILLS
            .iter()
            .map(|entry| (entry.skill_id, entry.owner, entry.slug, entry.resource_path))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);

        let first_root = std::path::Path::new("/bundle-revision-one");
        let second_root = std::path::Path::new("/bundle-revision-two");
        let first_ids = bundled_system_skill_catalog_entries(first_root)
            .expect("first revision entries")
            .into_iter()
            .map(|entry| entry.skill_id)
            .collect::<Vec<_>>();
        let second_ids = bundled_system_skill_catalog_entries(second_root)
            .expect("second revision entries")
            .into_iter()
            .map(|entry| entry.skill_id)
            .collect::<Vec<_>>();
        assert_eq!(first_ids, second_ids);
    }

    #[test]
    fn bundled_manifest_bytes_participate_in_bundle_hash() {
        let current = bundled_system_skills_hash();
        let mut changed_manifest = BUNDLED_SKILLS_MANIFEST_BYTES.to_vec();
        changed_manifest.extend_from_slice(b"\n# revision marker\n");
        assert_ne!(
            current,
            bundled_system_skills_hash_with_manifest(changed_manifest.as_slice())
        );
    }

    #[test]
    fn cleanup_only_removes_bundle_managed_directories() {
        let runtime_home = tempfile::tempdir().expect("runtime home");
        let base = runtime_home.path().join("skills").join("system");
        std::fs::create_dir_all(base.as_path()).expect("create system skills base");

        let active_hash = bundled_system_skills_hash();
        let old_hash = "0".repeat(64);
        assert!(is_bundle_hash_dir_name(old_hash.as_str()));
        assert!(is_bundle_staging_dir_name(
            format!(".staging-{old_hash}-test").as_str()
        ));

        let old_bundle = base.join(old_hash.as_str());
        let old_staging = base.join(format!(".staging-{old_hash}-test"));
        let custom_root = base.join("custom-system-root");
        std::fs::create_dir_all(old_bundle.as_path()).expect("create old bundle dir");
        std::fs::create_dir_all(old_staging.as_path()).expect("create old staging dir");
        std::fs::create_dir_all(custom_root.as_path()).expect("create custom dir");

        let roots = materialize_bundled_system_skill_roots(runtime_home.path())
            .expect("materialize bundled system skills");

        assert_eq!(roots.len(), 1);
        assert!(base.join(active_hash).is_dir());
        assert!(!old_bundle.exists());
        assert!(!old_staging.exists());
        assert!(custom_root.exists());
    }
}
