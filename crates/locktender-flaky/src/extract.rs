//! Failure extraction from gate logs and JUnit XML, and the `stage:...` fallback ids it produces.

use std::collections::BTreeMap;

use crate::junit::{self, parse_junit_xml_audit};
use crate::{ExtractedLogAudit, FlakyConfig, LanguageRegistry};

/// Extracts up to 6 context lines around `test_id` (such as a `panicked at ...` or error message)
/// for inclusion in `[locktender:main-flake]` diagnostics.
pub fn extract_test_log_excerpt(log_text: &str, test_id: &str) -> Option<String> {
    if test_id.trim().is_empty() {
        return None;
    }
    let lines: Vec<&str> = log_text.lines().collect();
    // Prefer the `---- <test_id> stdout ----` / panic block over a terse summary line when present:
    let best_idx = lines
        .iter()
        .position(|l| l.contains(test_id) && (l.contains("stdout ----") || l.contains("panicked")))
        .or_else(|| lines.iter().position(|l| l.contains(test_id)))?;
    let end = (best_idx + 6).min(lines.len());
    let snippet: Vec<&str> = lines[best_idx..end]
        .iter()
        .map(|l| l.trim_end())
        .filter(|l| !l.trim().is_empty())
        .collect();
    if snippet.is_empty() {
        None
    } else {
        Some(snippet.join("\n"))
    }
}

pub const STAGE_BUILD_OR_SUITE_ABORT: &str = "stage:build_or_suite_abort";
pub const STAGE_JUNIT_SUITE_ERROR: &str = "stage:junit_suite_error";

/// Stage-level fallbacks (`stage:...`) are audited for observability but never injected into
/// `LOCKTENDER_QUARANTINED_TESTS`, preventing an entire gate stage from ever being defanged.
pub fn is_quarantinable_test_id(test_id: &str) -> bool {
    let t = test_id.trim();
    !t.is_empty() && !t.starts_with("stage:")
}

/// Shortens verbose gate stage headers into crisp TUI labels that fit comfortably in 80–120 cols.
pub fn shorten_stage_name(raw: &str) -> String {
    shorten_stage_name_with_aliases(raw, &BTreeMap::new())
}

/// Applies project-configured prefix/exact aliases (`[telemetry] stage_aliases` in `locktender.toml`)
/// before falling back to generic 34-char trimming, keeping `locktender-flaky` free of project-specific names.
pub fn shorten_stage_name_with_aliases(raw: &str, aliases: &BTreeMap<String, String>) -> String {
    let trimmed = raw.trim();
    for (prefix, short) in aliases {
        if !prefix.is_empty() && trimmed.starts_with(prefix.as_str()) {
            return short.clone();
        }
    }
    trimmed.chars().take(34).collect()
}

pub(crate) fn push_unique(vec: &mut Vec<String>, item: String) {
    if !item.is_empty() && !vec.contains(&item) {
        vec.push(item);
    }
}

/// Blends structured JUnit XML (`LOCKTENDER_JUNIT_PATH`, when present) with the built-in language packs.
pub fn extract_audit_from_junit_and_log(
    junit_xml: Option<&str>,
    log_text: &str,
) -> ExtractedLogAudit {
    let reg = LanguageRegistry::with_builtins();
    extract_audit_with_registry(junit_xml, log_text, &reg)
}

/// Blends structured JUnit XML with a configured `LanguageRegistry` (built-in + `languages_dir` + `custom_failure_prefixes`).
pub fn extract_audit_with_registry(
    junit_xml: Option<&str>,
    log_text: &str,
    registry: &LanguageRegistry,
) -> ExtractedLogAudit {
    let mut base = registry.extract_log_audit(log_text);
    if let Some(xml) = junit_xml {
        let (junit_failed, junit_qhits) = parse_junit_xml_audit(xml);
        if !junit_failed.is_empty() {
            let junit_has_suite_abort = junit_failed.iter().any(|id| !is_quarantinable_test_id(id));
            // Only replace a single generic `stage:<name>` fallback when JUnit explicitly declares
            // a matching `<testsuite name="...">` for that exact stage (fail-closed so a failing
            // `Typecheck` / `Lint` stage can NEVER be masked by a quarantined test in another suite!).
            let junit_suites: Vec<String> = junit::extract_junit_testsuite_names(xml)
                .into_iter()
                .map(|s| s.to_ascii_lowercase())
                .filter(|s| s.len() >= 3)
                .collect();
            let stage_explained_by_junit = base.failed_tests.len() == 1
                && !is_quarantinable_test_id(&base.failed_tests[0])
                && base.failed_tests[0] != STAGE_BUILD_OR_SUITE_ABORT
                && base.failed_tests[0] != "stage:slot-timeout"
                && !junit_has_suite_abort
                && base.failed_tests[0]
                    .strip_prefix("stage:")
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| s.len() >= 3)
                    .is_some_and(|st| {
                        junit_suites
                            .iter()
                            .any(|sn| sn == &st || st.contains(sn) || sn.contains(&st))
                    });
            if stage_explained_by_junit {
                base.failed_tests.clear();
            }
            let mut merged = junit_failed;
            for existing in base.failed_tests {
                push_unique(&mut merged, existing);
            }
            base.failed_tests = merged;
        }
        for q in junit_qhits {
            push_unique(&mut base.quarantine_hits, q);
        }
    }
    base
}

/// Convenience helper loading `FlakyConfig` (`languages_dir` + `custom_failure_prefixes`).
pub fn extract_audit_with_config(
    junit_xml: Option<&str>,
    log_text: &str,
    cfg: &FlakyConfig,
) -> ExtractedLogAudit {
    let reg =
        LanguageRegistry::from_config(cfg.languages_dir.as_deref(), &cfg.custom_failure_prefixes)
            .unwrap_or_else(|_| {
                let mut fallback = LanguageRegistry::with_builtins();
                fallback.append_custom_prefixes(&cfg.custom_failure_prefixes);
                fallback
            });
    extract_audit_with_registry(junit_xml, log_text, &reg)
}
