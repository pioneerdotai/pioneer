//! Gateway-owned development runs for managed App Project copies.
use super::*;
use pioneer_protocol::app_environment as args;
operations! {
 Create,"apps_env_create","Allocate a persistent Linux environment for an open project copy. Imports portable drafts or selected local import_files into a fresh managed copy. Returns the actual copy_id. Set allow_admin=false to disable guest administrator commands. Start separately.";
 List,"apps_env_list","List accessible environments. Pass next_after as after.";
 Get,"apps_env_get","Read state, version, boot_id, resources and project identity.";
 Start,"apps_env_start","Start the saved environment, installing the runtime and pinned image on first use.";
 Stop,"apps_env_stop","Stop the VM and all processes. Retain installed tools and unsaved files.";
 Restart,"apps_env_restart","Restart this VM. Optionally replace the allowed guest dev_ports. Invalidates process handles.";
 Remove,"apps_env_remove","Delete the environment and installed tools. Retain the project disk and revisions.";
 Exec,"apps_env_exec","Run program and args in /workspace/project. cwd is relative. Use admin only for system installation, stdin for interactive input, background for servers. Supply timeout_ms and wait_ms independently.";
 Processes,"apps_env_processes","List bounded process history for this boot.";
 ProcessGet,"apps_env_process_get","Get status and exit_code when available.";
 ProcessOutput,"apps_env_process_output","Read a bounded page of untrusted stdout and stderr from cursor. Check gap and next_cursor.";
 ProcessInput,"apps_env_process_input","Write text, base64 or eof at the next stdin byte offset.";
 ProcessStop,"apps_env_process_stop","Cancel a process in this boot and confirm its exit.";
}
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
mod live;
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
pub(in crate::message::apps) use live::{Registry, launch_dev, orphan_cleanup, recover, shutdown};
#[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
pub(super) use live::{before_close, capture, discard, edit, package, project_dev, read, run};
#[cfg(all(target_os = "macos", target_arch = "x86_64"))]
pub(super) async fn run(_: &AppsHandler, _: &str, _: Access, _: Request) -> Result<Value> {
    anyhow::bail!("apps.unavailable")
}

pub(super) fn capabilities(p: &MessageProcessor, a: &Access) -> Value {
    let mut v = json!({"available":false,"platform":super::super::architecture().ok(),"requires":"Explicit Apps, unrestricted full access, app management and virtualization","virtualization":"unknown","operations":a.operations.iter().filter(|n|n.starts_with("apps_env_")).collect::<Vec<_>>()});
    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    if a.operations.contains(&"apps_env_get") {
        v["runtime"] = live::readiness(p);
        v["limits"] = json!({"cpus":[1,64],"memory_mib":[512,65536],"disk_mib":[512,262144],"jobs_per_boot":128,"simultaneous_jobs":32,"log_tail_bytes":1048576,"command_timeout_ms":86400000});
        v["managed_package_prepare"] = json!(a.operations.contains(&"apps_package_prepare"));
        v["managed_dev"] = json!(
            a.operations.contains(&"apps_dev_add") && a.operations.contains(&"apps_env_exec")
        );
        v["guest_admin"] = json!(a.operations.contains(&"apps_env_exec"));
        v["available"] = json!(
            a.operations.contains(&"apps_env_create")
                && super::super::architecture().is_ok()
                && v["runtime"]["recovered"] == true
        );
    }
    v["reason"] = if super::super::architecture().is_err() {
        json!("unsupported_platform")
    } else if !a.operations.contains(&"apps_env_get") {
        json!("permission_or_catalog")
    } else if v["runtime"]["recovered"] != true {
        json!("recovery_pending")
    } else if v["runtime"]["engine_ready"] != true {
        json!("engine_on_demand")
    } else {
        Value::Null
    };
    v
}

#[cfg(test)]
pub(super) fn sample(name: &str) -> Value {
    match name {
        "apps_env_create" => {
            json!({"request_id":"r","copy_id":"c","project_id":"p","generation":0})
        }
        "apps_env_list" => json!({}),
        "apps_env_get" => json!({"env_id":"e"}),
        "apps_env_exec" => json!({"env_id":"e","boot_id":"b","request_id":"r","program":"true"}),
        "apps_env_processes" => json!({"env_id":"e","boot_id":"b"}),
        "apps_env_process_input" => {
            json!({"env_id":"e","boot_id":"b","request_id":"r","process_id":"p","offset":0,"eof":true})
        }
        "apps_env_process_stop" => {
            json!({"env_id":"e","boot_id":"b","request_id":"r","process_id":"p"})
        }
        "apps_env_process_get" | "apps_env_process_output" => {
            json!({"env_id":"e","boot_id":"b","process_id":"p"})
        }
        _ => json!({"env_id":"e","expected_version":1,"request_id":"r"}),
    }
}
