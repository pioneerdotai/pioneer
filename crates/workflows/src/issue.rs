//! Validation diagnostics are data. Messages are safe to display, never parsed.
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Issue {
    #[serde(skip)]
    related: Vec<Issue>,
    #[serde(flatten)]
    pub diagnostic: BTreeMap<String, serde_json::Value>,
    pub code: &'static str,
    pub path: String,
    pub message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_types: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_types: Option<BTreeMap<String, String>>,
}

impl Issue {
    pub(crate) fn new(code: &'static str, path: impl Into<String>, message: &'static str) -> Self {
        let suggestion = match code {
            "invalid-map-reference" | "optional-branch" => Some(
                "Check the earlier step ID and output path. Use an ordered step array for optional branches.",
            ),
            "duplicate-step-id" => Some("Rename the duplicate and update downstream references."),
            "incompatible-schema" => Some(
                "Compare required fields and types with the previous output or insert a mapping.",
            ),
            "invalid-template" => Some("Replace double braces with a dollar-brace reference."),
            "invalid-predicate" => {
                Some("Check the operand roots and operator in workflow_catalog.")
            }
            "invalid-step" | "invalid_definition" | "invalid-schema" => {
                Some("Check the indicated path against workflow_catalog kind=schema.")
            }
            "invalid-label" => Some("Use a nonempty resumeLabel or omit the field."),
            "missing-workflow" => {
                Some("Publish the dependency first or include its local key in the bundle.")
            }
            "invalid-suspend-data" => {
                Some("Check the payload against suspendSchema. Only the answer uses resumeSchema.")
            }
            "invalid-date" | "invalid-duration" | "invalid-concurrency" => {
                Some("Use a constant or a single mapping path, for example requestContextPath.")
            }
            _ => None,
        };
        let mut diagnostic = BTreeMap::new();
        if let Some(hint) = suggestion {
            diagnostic.insert("suggestion".into(), hint.into());
        }
        Self {
            related: vec![],
            diagnostic,
            code,
            path: path.into(),
            message,
            step_id: None,
            reference: None,
            expected: None,
            actual: None,
            expected_types: None,
            actual_types: None,
        }
    }
    pub(crate) fn step(mut self, id: &str) -> Self {
        self.step_id = Some(id.to_owned());
        self
    }
    pub(crate) fn reference(mut self, name: &str) -> Self {
        // Never echo a prompt or a malformed expression in a diagnostic.
        if !name.chars().any(char::is_control) {
            self.reference = Some(name.into());
        }
        self
    }
    pub(crate) fn schema(
        mut self,
        expected: &BTreeMap<String, String>,
        actual: &BTreeMap<String, String>,
    ) -> Self {
        self.expected = Some(expected.keys().cloned().collect());
        self.actual = Some(actual.keys().cloned().collect());
        self.expected_types = Some(expected.clone());
        self.actual_types = Some(actual.clone());
        self
    }
    pub(crate) fn check(issues: Vec<Self>) -> anyhow::Result<()> {
        let mut issues = issues.into_iter();
        if let Some(mut first) = issues.next() {
            first.related.extend(issues);
            return Err(first.into());
        }
        Ok(())
    }
    pub(crate) fn all(mut self) -> Vec<Self> {
        let related = std::mem::take(&mut self.related);
        std::iter::once(self).chain(related).collect()
    }
    pub(crate) fn from_error(error: &anyhow::Error) -> Self {
        error.downcast_ref::<Self>().cloned().unwrap_or_else(|| {
            Self::new(
                "invalid_definition",
                "definition",
                "Invalid workflow definition.",
            )
        })
    }
}
impl std::fmt::Display for Issue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {} ({})", self.path, self.code, self.message)
    }
}
impl std::error::Error for Issue {}
