//! Pure, side-effect free decisions over the snapshot before a fork.
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;

pub const OPS: &[&str] = &[
    "eq",
    "ne",
    "gt",
    "gte",
    "lt",
    "lte",
    "in",
    "notIn",
    "exists",
    "notExists",
    "truthy",
    "falsy",
    "and",
    "or",
    "not",
];

fn path(raw: &str) -> &str {
    let s = raw.trim();
    s.strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(s)
        .trim()
}
fn context_path(v: &Value) -> Option<String> {
    ["systemContext", "requestContext", "state"]
        .iter()
        .find_map(|root| {
            let path = v.get(format!("{root}Path"))?.as_str()?;
            Some(if path.is_empty() {
                root.to_string()
            } else {
                format!("{root}.{path}")
            })
        })
}
pub(super) fn context_paths(v: &Value, paths: &mut std::collections::BTreeSet<Vec<String>>) {
    if let Some(raw) = v
        .get("path")
        .and_then(Value::as_str)
        .map(path)
        .map(str::to_owned)
        .or_else(|| context_path(v))
    {
        let keys = raw.split('.').map(str::to_owned).collect::<Vec<_>>();
        if matches!(
            keys[0].as_str(),
            "state" | "systemContext" | "requestContext"
        ) {
            paths.insert(keys);
        }
    }
    for field in ["arg", "left", "right", "value"] {
        if let Some(child) = v.get(field) {
            context_paths(child, paths);
        }
    }
    if let Some(args) = v["args"].as_array() {
        for arg in args {
            context_paths(arg, paths);
        }
    }
}
pub fn valid(p: &Value, prior: &impl Fn(&str) -> bool) -> bool {
    let scalar = |v: &Value| !v.is_object() && !v.is_array();
    let reference = |v: &Value| {
        v.as_str().is_some_and(|s| {
            let mut keys = path(s).split('.');
            match keys.next() {
                Some("inputData" | "initData" | "requestContext" | "systemContext" | "state") => {
                    true
                }
                Some("stepResults") => keys.next().is_some_and(prior),
                _ => false,
            }
        })
    };
    let operand = |v: &Value| {
        v.as_object().is_some_and(|m| {
            m.len() == 1
                && (v.get("literal").is_some_and(scalar)
                    || reference(&v["path"])
                    || context_path(v).is_some())
        })
    };
    let Some(obj) = p.as_object() else {
        return false;
    };
    match p["op"].as_str() {
        Some("and" | "or") => {
            obj.len() == 2
                && p["args"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty() && a.iter().all(|x| valid(x, prior)))
        }
        Some("not") => obj.len() == 2 && valid(&p["arg"], prior),
        Some("exists" | "notExists") => obj.len() == 2 && reference(&p["path"]),
        Some("truthy" | "falsy") => obj.len() == 2 && operand(&p["value"]),
        Some("in" | "notIn") => {
            obj.len() == 3
                && operand(&p["value"])
                && p["set"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty() && a.iter().all(scalar))
        }
        Some("eq" | "ne" | "gt" | "gte" | "lt" | "lte") => {
            obj.len() == 3 && operand(&p["left"]) && operand(&p["right"])
        }
        _ => false,
    }
}

pub struct Context<'a> {
    pub extra: Option<&'a Value>,
    pub initial: &'a Value,
    pub current: &'a Value,
    pub results: BTreeMap<&'a str, &'a Value>,
}
impl Context<'_> {
    fn lookup<'a>(&'a self, raw: &str) -> Option<std::borrow::Cow<'a, Value>> {
        let mut keys = path(raw).split('.').peekable();
        let mut v = match keys.next()? {
            ns @ ("requestContext" | "systemContext" | "state") => self.extra?.get(ns)?,
            "initData" => self.initial,
            "inputData" => self.current,
            "stepResults" => *self.results.get(keys.next()?).filter(|x| !x.is_null())?,
            _ => return None,
        };
        while let Some(k) = keys.next() {
            if let Some(a) = v.as_array() {
                if k == "length" && keys.peek().is_none() {
                    return Some(std::borrow::Cow::Owned(Value::from(a.len())));
                }
                let i = k.parse::<usize>().ok()?;
                if i.to_string() != k {
                    return None;
                }
                v = a.get(i)?;
            } else {
                v = v.get(k)?
            }
        }
        Some(std::borrow::Cow::Borrowed(v))
    }
    fn value<'a>(&'a self, operand: &'a Value) -> Option<std::borrow::Cow<'a, Value>> {
        if let Some(v) = operand.get("literal") {
            Some(std::borrow::Cow::Borrowed(v))
        } else {
            if let Some(path) = context_path(operand) {
                return self.lookup(&path);
            }
            self.lookup(operand["path"].as_str()?)
        }
    }
    pub fn matches(&self, p: &Value) -> bool {
        let op = p["op"].as_str().unwrap_or_default();
        match op {
            "and" => p["args"]
                .as_array()
                .unwrap()
                .iter()
                .all(|x| self.matches(x)),
            "or" => p["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|x| self.matches(x)),
            "not" => !self.matches(&p["arg"]),
            "exists" | "notExists" => {
                self.lookup(p["path"].as_str().unwrap()).is_some() == (op == "exists")
            }
            "truthy" | "falsy" => {
                self.value(&p["value"]).is_some_and(|v| {
                    !v.is_null()
                        && v.as_bool() != Some(false)
                        && v.as_str() != Some("")
                        && v.as_f64() != Some(0.)
                }) == (op == "truthy")
            }
            "in" | "notIn" => {
                self.value(&p["value"])
                    .is_some_and(|v| p["set"].as_array().unwrap().iter().any(|x| equal(x, &v)))
                    == (op == "in")
            }
            _ => {
                let (Some(l), Some(r)) = (self.value(&p["left"]), self.value(&p["right"])) else {
                    return false;
                };
                if matches!(op, "eq" | "ne") {
                    return equal(&l, &r) == (op == "eq");
                }
                let cmp = match (&*l, &*r) {
                    (Value::Number(a), Value::Number(b)) => a.as_f64().partial_cmp(&b.as_f64()),
                    (Value::String(a), Value::String(b)) => {
                        Some(a.encode_utf16().cmp(b.encode_utf16()))
                    }
                    _ => None,
                };
                matches!(
                    (cmp, op),
                    (Some(Ordering::Less), "lt" | "lte")
                        | (Some(Ordering::Greater), "gt" | "gte")
                        | (Some(Ordering::Equal), "lte" | "gte")
                )
            }
        }
    }
}
fn equal(l: &Value, r: &Value) -> bool {
    match (l, r) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(_) | Value::Object(_), _) => std::ptr::eq(l, r),
        _ => l == r,
    }
}
