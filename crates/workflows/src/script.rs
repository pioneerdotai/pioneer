//! Parse untrusted source without evaluating it or starting a VM. The guest
//! interpreter is the authority for runtime semantics and installed modules.
use crate::Issue;
use serde_json::json;
use tree_sitter::{Node, Parser};

// Resolve only a direct lookup on the injected dictionary. Any other use
// (including an alias or destructuring) still needs a declaration in secrets.
fn secret_name(object: Node<'_>, source: &str) -> Option<String> {
    let access = object.parent()?;
    let index = match access.kind() {
        "subscript" if access.child_by_field_name("value")? == object => {
            access.child_by_field_name("subscript")?
        }
        "subscript_expression" if access.child_by_field_name("object")? == object => {
            access.child_by_field_name("index")?
        }
        "member_expression" if access.child_by_field_name("object")? == object => {
            let property = access.child_by_field_name("property")?;
            return Some(source[property.byte_range()].to_owned());
        }
        "attribute" if access.child_by_field_name("object")? == object => {
            let method = access.child_by_field_name("attribute")?;
            let call = access.parent()?;
            if &source[method.byte_range()] != "get"
                || call.kind() != "call"
                || call.child_by_field_name("function")? != access
            {
                return None;
            }
            call.child_by_field_name("arguments")?.named_child(0)?
        }
        _ => return None,
    };
    let text = &source[index.byte_range()];
    if !matches!(index.kind(), "string" | "template_string") || text.contains('\\') {
        return None;
    }
    let quote = text.chars().next()?;
    if !matches!(quote, '\'' | '"' | '`') || (quote == '`' && text.contains("${")) {
        return None;
    }
    let name = text.strip_prefix(quote)?.strip_suffix(quote)?;
    (!name.contains(quote)).then(|| name.to_owned())
}

pub(super) fn references(
    language: &str,
    source: &str,
    path: &str,
    step: &str,
) -> anyhow::Result<Vec<(Option<String>, usize)>> {
    let grammar = match language {
        "python" => tree_sitter_python::LANGUAGE,
        "node" => tree_sitter_javascript::LANGUAGE,
        _ => anyhow::bail!("invalid language"),
    };
    let mut parser = Parser::new();
    parser.set_language(&grammar.into())?;
    let tree = parser
        .parse(source, None)
        .ok_or_else(|| anyhow::anyhow!("parse failed"))?;
    let mut cursor = tree.walk();
    let mut references = Vec::new();
    loop {
        let node = cursor.node();
        let position = node.start_position();
        if node.is_error() || node.is_missing() {
            let mut issue = Issue::new(
                "invalid-code",
                path,
                "Fix the syntax at the indicated line and column.",
            )
            .step(step);
            issue.diagnostic.insert("language".into(), json!(language));
            issue
                .diagnostic
                .insert("line".into(), json!(position.row + 1));
            issue
                .diagnostic
                .insert("column".into(), json!(position.column + 1));
            return Err(issue.into());
        }
        if node.kind() == "identifier" && &source[node.byte_range()] == "secret_urls" {
            references.push((secret_name(node, source), position.row + 1));
        }
        if cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return Ok(references);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn both_languages_discover_literal_and_dynamic_references_without_running_scripts() {
        for (lang, code) in [
            (
                "python",
                "# secret_urls['IGNORE']\nurl = secret_urls['KEY']\nsecret_urls[key]",
            ),
            (
                "node",
                "// secret_urls['IGNORE']\nconst url = secret_urls.KEY;\nreturn await fetch(secret_urls[key]);",
            ),
            (
                "python",
                "# optional key\nurl = secret_urls.get('KEY')\nurls = secret_urls",
            ),
            (
                "node",
                "// computed key\nconst url = secret_urls[`KEY`];\nreturn secret_urls[`${key}`];",
            ),
        ] {
            assert_eq!(
                references(lang, code, "source", "s").unwrap(),
                vec![(Some("KEY".into()), 2), (None, 3)]
            );
            let error = references(lang, "x = 3\ny = )", "source", "s").unwrap_err();
            assert_eq!(error.downcast_ref::<Issue>().unwrap().diagnostic["line"], 2);
        }
    }
}
