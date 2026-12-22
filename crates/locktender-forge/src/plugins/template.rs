//! `${ENV_VAR}` placeholder expansion and webhook body template rendering.

use std::collections::BTreeMap;

use super::PluginEventEnvelope;

fn expand_env_placeholders_inner(
    input: &str,
    plugin_env: &BTreeMap<String, String>,
    json_escape: bool,
) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let key = after[..end].trim();
        let valid_key =
            !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if valid_key {
            if let Some(val) = plugin_env
                .get(key)
                .cloned()
                .or_else(|| std::env::var(key).ok())
            {
                if json_escape {
                    out.push_str(&json_escape_inner(&val));
                } else {
                    out.push_str(&val);
                }
            }
        } else {
            out.push_str("${");
            out.push_str(&after[..=end]);
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

pub(super) fn expand_env_placeholders(
    input: &str,
    plugin_env: &BTreeMap<String, String>,
) -> String {
    expand_env_placeholders_inner(input, plugin_env, false)
}

fn json_escape_inner(raw: &str) -> String {
    let encoded = serde_json::to_string(raw).unwrap_or_else(|_| "\"\"".to_owned());
    encoded
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(&encoded)
        .to_owned()
}

pub(super) fn render_webhook_body(
    template: Option<&str>,
    plugin_env: &BTreeMap<String, String>,
    envelope: &PluginEventEnvelope,
    raw_json: &[u8],
) -> Vec<u8> {
    let Some(tpl) = template.map(str::trim).filter(|s| !s.is_empty()) else {
        return raw_json.to_vec();
    };
    // Expand `${ENV_VAR}` strictly on the trusted static template BEFORE substituting untrusted
    // event fields (`{{subject}}`, `{{markdown_body}}`, `{{payload}}`) so PR titles containing
    // literal `${SECRET}` can never exfiltrate host environment variables.
    let env_expanded = expand_env_placeholders_inner(tpl, plugin_env, true);
    // Single left-to-right pass: each `{{name}}` in the template is substituted exactly once and
    // substituted (PR-controlled) text is never rescanned for further placeholders.
    let mut out = String::with_capacity(env_expanded.len());
    let mut rest = env_expanded.as_str();
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            rest = &rest[start..];
            break;
        };
        let value = match &after[..end] {
            "event" => json_escape_inner(&envelope.event),
            "repo" => json_escape_inner(&envelope.repo),
            "target_branch" => json_escape_inner(&envelope.target_branch),
            "priority" => json_escape_inner(&envelope.priority),
            "subject" => json_escape_inner(&envelope.subject),
            "markdown_body" => json_escape_inner(&envelope.markdown_body),
            "timestamp" => envelope.timestamp.to_string(),
            "payload" => serde_json::to_string(&envelope.payload).unwrap_or_else(|_| "{}".into()),
            _ => {
                // Unknown placeholder: keep the literal `{{` and continue scanning after it.
                out.push_str("{{");
                rest = after;
                continue;
            }
        };
        out.push_str(&value);
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    out.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::sample_event_envelope;

    #[test]
    fn body_template_never_rescans_substituted_pr_text_for_placeholders() {
        let mut env = BTreeMap::new();
        env.insert("GITHUB_TOKEN".into(), "ghs_secret".into());
        let mut envelope = sample_event_envelope("pr.conflict", "corp/app", "main", 1_765_960_000);
        envelope.subject = "evil {{payload}} {{markdown_body}} ${GITHUB_TOKEN}".into();
        envelope.markdown_body = "body {{subject}}".into();
        let tpl =
            r#"{"title":"{{subject}}","md":"{{markdown_body}}","p":{{payload}},"x":"{{unknown}}"}"#;
        let body = render_webhook_body(Some(tpl), &env, &envelope, b"{}");
        let body_str = String::from_utf8(body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&body_str)
            .unwrap_or_else(|e| panic!("invalid JSON `{body_str}`: {e}"));
        assert_eq!(
            parsed["title"],
            "evil {{payload}} {{markdown_body}} ${GITHUB_TOKEN}"
        );
        assert_eq!(parsed["md"], "body {{subject}}");
        assert_eq!(parsed["x"], "{{unknown}}");
        assert_eq!(parsed["p"], envelope.payload);
        assert!(!body_str.contains("ghs_secret"));
    }
}
