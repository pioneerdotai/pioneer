//! An app requests capabilities. Physical names, credentials and limits belong to Gateway.
use serde::Deserialize;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    #[serde(default, deserialize_with = "present")]
    pub postgres: Option<Postgres>,
    #[serde(default, deserialize_with = "present")]
    pub kividb: Option<Kivi>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Postgres {
    #[serde(default)]
    pub extensions: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kivi {
    #[serde(default)]
    pub lua: bool,
}

/// Shared by the manifest parser and the privileged extension installer.
pub const SUPPORTED_POSTGRES_EXTENSIONS: &[&str] =
    &["pg_trgm", "vector", "unaccent", "citext", "ltree", "hstore"];

pub fn supported_postgres_extension(name: &str) -> bool {
    SUPPORTED_POSTGRES_EXTENSIONS.contains(&name)
}

impl Resources {
    pub fn empty(&self) -> bool {
        self.postgres.is_none() && self.kividb.is_none()
    }

    pub(crate) fn parse(value: &serde_json::Value) -> Result<Self, crate::ManifestError> {
        let invalid = || crate::ManifestError::new("invalid_resources", "app.json/resources");
        if value
            .as_object()
            .is_none_or(|fields| fields.values().any(|v| !v.is_object()))
        {
            return Err(invalid());
        }
        let resources: Self = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        if let Some(pg) = &resources.postgres {
            let mut seen = std::collections::BTreeSet::new();
            for extension in &pg.extensions {
                if !supported_postgres_extension(extension) || !seen.insert(extension) {
                    return Err(invalid());
                }
            }
        }
        Ok(resources)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn resources_are_closed_and_never_accept_credentials() {
        for value in [
            json!({"postgres":null}),
            json!({"postgres":{"url":"x"}}),
            json!({"kividb":{"prefix":"*"}}),
            json!({"kividb":{"lua":1}}),
            json!({"postgres":{"extensions":["vector","vector"]}}),
            json!({"postgres":{"extensions":["adminpack"]}}),
            json!({"redis":{}}),
        ] {
            assert!(Resources::parse(&value).is_err());
        }
        let both = Resources::parse(
            &json!({"postgres":{"extensions":["pg_trgm","vector"]},"kividb":{"lua":true}}),
        )
        .unwrap();
        assert!(both.kividb.unwrap().lua);
        assert!(
            Resources::parse(&json!({"postgres":{}}))
                .unwrap()
                .kividb
                .is_none()
        );
    }
    #[test]
    fn manifest_requires_a_runtime_and_round_trips_resource_declarations() {
        let mut doc = json!({
            "name":"Slate", "slug":"slate", "version":"1.0.0",
            "shortDescription":"Example", "developer":{"name":"Pioneer"},
            "icon":{"light":"icon.png","dark":"icon.png"}
        });
        let parse = |value: &serde_json::Value| {
            crate::AppManifest::parse(&serde_json::to_vec(value).unwrap())
        };
        assert!(parse(&doc).unwrap().resources().empty());
        doc["resources"] = json!({"postgres":{}, "kividb":{"lua":true}});
        assert_eq!(parse(&doc).unwrap_err().code, "runtime_required");
        doc["runtime"] = json!({"environment":"node","cwd":"runtime","command":["node","server.mjs"],"port":3000,"readiness":{"path":"/api/health"}});
        let manifest = parse(&doc).unwrap();
        assert_eq!(manifest.document()["resources"], doc["resources"]);
        assert!(manifest.resources().kividb.as_ref().unwrap().lua);
    }
}
