//! Management RPC for headless Gateway-to-Gateway links.
//! Peer credentials are never part of this API.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Machine {
    pub id: String,
    pub name: String,
    pub os: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Ssh {
    pub server: String,
    pub port: u16,
    pub key: String,
    pub fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub address: String,
    #[serde(default)]
    pub ssh: Option<Ssh>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Connecting,
    Online,
    Offline,
    Paused,
    Revoked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RouteState {
    Idle,
    Checking,
    Active,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Link {
    pub peer: Machine,
    pub routes: Vec<Route>,
    pub created: u64,
    pub last_seen: Option<u64>,
    pub status: Status,
    pub active_route: Option<usize>,
    /// Transient observations in the same order as routes.
    #[serde(default)]
    pub route_states: Vec<RouteState>,
    pub error: Option<Problem>,
    pub paused: bool,
    pub revision: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Overview {
    pub local: Machine,
    pub links: Vec<Link>,
    pub ssh_keys: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Problem {
    InvalidAddress,
    LocalAddress,
    InvalidCode,
    Expired,
    Duplicate,
    SameGateway,
    WrongGateway,
    KeyChanged,
    Unreachable,
    Incompatible,
    Ssh,
    Conflict,
    Storage,
    Busy,
    Revoked,
    Paused,
    Forbidden,
}

// Settings intent debugging must not emit pairing material.
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatewayLinks([redacted])")
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    List,
    Access {
        revision: String,
    },
    // A missing grant means "insert if absent". Removing requires the
    // version observed for this specific checkbox, not the entire page.
    ToggleAccess {
        revision: String,
        workspace: String,
        remote: Option<String>,
        grant: Option<String>,
    },
    Invite,
    Fingerprint {
        server: String,
        port: u16,
    },
    Preview {
        route: Route,
        code: String,
    },
    Pair {
        route: Route,
        code: String,
        peer_id: String,
    },
    Check {
        revision: String,
        route: Route,
    },
    Routes {
        revision: String,
        routes: Vec<Route>,
    },
    Pause {
        revision: String,
        paused: bool,
    },
    Retry {
        revision: String,
    },
    Unlink {
        revision: String,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reply {
    Overview {
        overview: Overview,
    },
    Invitation {
        code: String,
        address: String,
        expires: u64,
    },
    Fingerprint {
        fingerprint: String,
    },
    Preview {
        peer: Machine,
    },
    Checked,
    Access {
        access: Access,
    },
    AccessChanged {
        grant: Option<String>,
    },
    Failed {
        problem: Problem,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Access {
    pub local: Vec<Space>,
    pub remote: Vec<Space>,
    pub grants: Vec<Grant>,
    pub problem: Option<Problem>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Space {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Grant {
    pub workspace: String,
    pub remote: Option<String>,
    pub id: String,
}

impl Access {
    pub fn grant(&self, workspace: &str, remote: Option<&str>) -> Option<&str> {
        self.grants
            .iter()
            .find(|g| g.workspace == workspace && g.remote.as_deref() == remote)
            .map(|g| g.id.as_str())
    }
    pub fn update(&mut self, workspace: String, remote: Option<String>, grant: Option<String>) {
        self.grants
            .retain(|g| g.workspace != workspace || g.remote != remote);
        if let Some(id) = grant {
            self.grants.push(Grant {
                workspace,
                remote,
                id,
            });
        }
    }
}
