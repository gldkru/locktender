//! Dependency-free JUnit XML `<testcase>` failure & quarantine-hit extractor (`RFC 0006` Section 2.1).
//!
//! Compatible with `pytest --junitxml`, `gotestsum --junitfile`, `playwright --reporter=junit`,
//! `vitest --reporter=junit`, `RspecJunitFormatter`, `cargo-nextest`, `dotnet test --logger junit`,
//! `phpunit --log-junit`, and Gradle/Maven Surefire XML.

use crate::push_unique;

fn unescape_xml_entities(input: &str) -> String {
    if !input.contains('&') {
        return input.to_owned();
    }
    input
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

fn extract_xml_attr(tag_head: &str, attr_name: &str) -> Option<String> {
    let bytes = tag_head.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        let rest = &tag_head[idx..];
        let Some(rel_pos) = rest.find(attr_name) else {
            break;
        };
        let pos = idx + rel_pos;
        let valid_prefix = pos == 0 || bytes[pos - 1].is_ascii_whitespace();
        let after_attr = pos + attr_name.len();
        if valid_prefix && after_attr < bytes.len() {
            let eq_slice = tag_head[after_attr..].trim_start();
            if let Some(after_eq) = eq_slice.strip_prefix('=') {
                let val_slice = after_eq.trim_start();
                if let Some(quote) = val_slice.chars().next()
                    && (quote == '"' || quote == '\'')
                {
                    let inner = &val_slice[1..];
                    if let Some(end_q) = inner.find(quote) {
                        return Some(unescape_xml_entities(inner[..end_q].trim()));
                    }
                }
            }
        }
        idx = after_attr;
    }
    None
}

pub fn parse_junit_xml_audit(xml: &str) -> (Vec<String>, Vec<String>) {
    let mut failed = Vec::new();
    let mut q_hits = Vec::new();
    let mut extracted_failure_cases = 0usize;
    let mut cursor = xml;

    while let Some(start) = cursor.find("<testcase") {
        let after_tag = &cursor[start + "<testcase".len()..];
        if !after_tag
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_whitespace() || c == '>' || c == '/')
        {
            cursor = after_tag;
            continue;
        }
        let Some(gt_idx) = after_tag.find('>') else {
            break;
        };
        let tag_head = &after_tag[..gt_idx];
        let self_closing = tag_head.trim_end().ends_with('/');
        let rest_after_open = &after_tag[gt_idx + 1..];

        let (inner_body, next_cursor) = if self_closing {
            ("", rest_after_open)
        } else if let Some(close_idx) = rest_after_open.find("</testcase>") {
            (
                &rest_after_open[..close_idx],
                &rest_after_open[close_idx + "</testcase>".len()..],
            )
        } else {
            (rest_after_open, "")
        };

        let name = extract_xml_attr(tag_head, "name").unwrap_or_default();
        let classname = extract_xml_attr(tag_head, "classname").unwrap_or_default();
        let canonical_id = if classname.is_empty() || classname == name {
            name
        } else if name.is_empty() {
            classname
        } else {
            format!("{classname}::{name}")
        };

        if !inner_body.is_empty() {
            let lower_body = inner_body.to_ascii_lowercase();
            if !canonical_id.is_empty()
                && lower_body.contains("<skipped")
                && lower_body.contains("locktender:quarantine")
            {
                push_unique(&mut q_hits, canonical_id);
            } else if lower_body.contains("<failure") || lower_body.contains("<error") {
                extracted_failure_cases += 1;
                if canonical_id.is_empty() {
                    push_unique(&mut failed, crate::STAGE_JUNIT_SUITE_ERROR.into());
                } else {
                    push_unique(&mut failed, canonical_id);
                }
            }
        }

        cursor = next_cursor;
    }

    // Verify `<testsuite failures="..." errors="...">` totals so suite-level collection/setup
    // errors without a `<testcase>` child can never be masked by a quarantined test in another suite.
    let declared_suite_problem_total = sum_declared_testsuite_problems(xml);
    if declared_suite_problem_total > extracted_failure_cases {
        push_unique(&mut failed, crate::STAGE_JUNIT_SUITE_ERROR.into());
    }

    (failed, q_hits)
}

/// Extracts all non-empty `<testsuite name="...">` names from a JUnit XML document so stage-to-JUnit
/// reconciliation only attributes a failed log stage to JUnit when the suite name matches that stage.
pub fn extract_junit_testsuite_names(xml: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut cursor = xml;
    while let Some(start) = cursor.find("<testsuite") {
        let after = &cursor[start + "<testsuite".len()..];
        if !after
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_whitespace() || c == '>' || c == '/')
        {
            cursor = after;
            continue;
        }
        let Some(gt) = after.find('>') else {
            break;
        };
        let head = &after[..gt];
        if let Some(name) = extract_xml_attr(head, "name") {
            let trimmed = name.trim().to_owned();
            if !trimmed.is_empty() {
                push_unique(&mut names, trimmed);
            }
        }
        cursor = &after[gt + 1..];
    }
    names
}

/// Computes effective declared `(failures + errors)` across `<testsuite>` elements using a tree
/// stack so nested suites (such as PHPUnit's `<testsuite name="All" failures="1"><testsuite
/// name="Unit" failures="1">...</testsuite></testsuite>`) never double-count rolled-up totals,
/// while sibling suites and suite-level boot errors (`errors="1"` with 0 child suites) still sum accurately.
fn sum_declared_testsuite_problems(xml: &str) -> usize {
    #[derive(Debug, Clone, Copy)]
    struct SuiteFrame {
        declared_failures: usize,
        declared_errors: usize,
        child_failures: usize,
        child_errors: usize,
    }

    let mut stack: Vec<SuiteFrame> = Vec::new();
    let mut top_level_failures = 0usize;
    let mut top_level_errors = 0usize;
    let mut pos = 0usize;
    let bytes = xml.as_bytes();

    while pos < bytes.len() {
        let Some(rel_lt) = xml[pos..].find('<') else {
            break;
        };
        let lt = pos + rel_lt;
        let rest = &xml[lt..];

        // Skip XML comments (`<!-- ... -->`) and CDATA (`<![CDATA[ ... ]]>`) cleanly.
        if rest.starts_with("<!--") {
            if let Some(end) = rest.find("-->") {
                pos = lt + end + 3;
                continue;
            }
            break;
        }
        if rest.starts_with("<![CDATA[") {
            if let Some(end) = rest.find("]]>") {
                pos = lt + end + 3;
                continue;
            }
            break;
        }

        let Some(rel_gt) = rest.find('>') else {
            break;
        };
        let tag_content = &rest[1..rel_gt];
        pos = lt + rel_gt + 1;

        if let Some(after_open) = tag_content.strip_prefix("testsuite")
            && after_open
                .chars()
                .next()
                .is_none_or(|c| c.is_ascii_whitespace() || c == '/')
        {
            let self_closing = tag_content.trim_end().ends_with('/');
            let failures = extract_xml_attr(after_open, "failures")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            let errors = extract_xml_attr(after_open, "errors")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            let frame = SuiteFrame {
                declared_failures: failures,
                declared_errors: errors,
                child_failures: 0,
                child_errors: 0,
            };
            if self_closing {
                if let Some(parent) = stack.last_mut() {
                    parent.child_failures = parent.child_failures.saturating_add(failures);
                    parent.child_errors = parent.child_errors.saturating_add(errors);
                } else {
                    top_level_failures = top_level_failures.saturating_add(failures);
                    top_level_errors = top_level_errors.saturating_add(errors);
                }
            } else {
                stack.push(frame);
            }
        } else if let Some(after_close) = tag_content.strip_prefix("/testsuite")
            && after_close.trim().is_empty()
            && let Some(frame) = stack.pop()
        {
            let eff_f = frame.declared_failures.max(frame.child_failures);
            let eff_e = frame.declared_errors.max(frame.child_errors);
            if let Some(parent) = stack.last_mut() {
                parent.child_failures = parent.child_failures.saturating_add(eff_f);
                parent.child_errors = parent.child_errors.saturating_add(eff_e);
            } else {
                top_level_failures = top_level_failures.saturating_add(eff_f);
                top_level_errors = top_level_errors.saturating_add(eff_e);
            }
        }
    }

    // Drain any unclosed truncated `<testsuite>` frames safely.
    while let Some(frame) = stack.pop() {
        let eff_f = frame.declared_failures.max(frame.child_failures);
        let eff_e = frame.declared_errors.max(frame.child_errors);
        if let Some(parent) = stack.last_mut() {
            parent.child_failures = parent.child_failures.saturating_add(eff_f);
            parent.child_errors = parent.child_errors.saturating_add(eff_e);
        } else {
            top_level_failures = top_level_failures.saturating_add(eff_f);
            top_level_errors = top_level_errors.saturating_add(eff_e);
        }
    }

    top_level_failures.saturating_add(top_level_errors)
}
