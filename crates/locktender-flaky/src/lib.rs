//! `locktender-flaky`: Pure polyglot test-failure parser, declarative TOML Language Pack registry,
//! JUnit XML extractor, and Run-But-Defang quarantine evaluator (`RFC 0005`, `RFC 0006`, `RFC 0008`).
//!
//! Zero async/network/SQLite dependencies — compiles in `<0.5s` alongside `locktender-core`.

pub mod builtin;
pub mod defang;
pub mod junit;
pub mod registry;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use locktender_core::{BatchId, SlotWarmth, UnixSecs};
use serde::{Deserialize, Serialize};

pub use defang::{DefangVerdict, evaluate_defang_check, pr_touches_failing_test};
pub use junit::parse_junit_xml_audit;
pub use registry::{
    LanguageFailureMatch, LanguageFailureRule, LanguagePack, LanguageRegistry, RuleCaptureMode,
    strip_line_col_suffix,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FlakyConfig {
    pub enabled: bool,
    pub quarantine_threshold: u32,
    pub window_hours: u64,
    pub quarantine_ttl_hours: u64,
    pub auto_resolve_passes: u32,
    /// Optional directory with `<lang>.toml` language packs loaded dynamically without recompiling Rust.
    pub languages_dir: Option<PathBuf>,
    /// Optional inline stdout failure prefixes (e.g. `["FAIL_CASE:"]`).
    pub custom_failure_prefixes: Vec<String>,
    /// Enables cross-batch `main-flake` detection across unrelated batches whose diffs do not touch the failing test.
    pub main_flake_enabled: bool,
    /// Minimum pairwise-disjoint unrelated batches failing on the same untouched `test_id` within `main_flake_window_hours`.
    pub main_flake_batch_threshold: usize,
    /// Rolling time window (in hours) for grouping cross-batch `main-flake` failures.
    pub main_flake_window_hours: u64,
    /// Hold cooldown (in seconds) before re-attempting held branches when `main_flake_auto_quarantine == false`
    /// (bypassed immediately whenever `main` advances or a new fix candidate arrives).
    pub main_flake_retry_cooldown_secs: u64,
    /// Opt-in temporary `LOCKTENDER_QUARANTINED_TESTS` injection for detected `main-flake`s until a branch
    /// touching the test's files/module lands or `main_flake_quarantine_ttl_hours` expires (never silent).
    pub main_flake_auto_quarantine: bool,
    /// TTL (in hours) for opt-in `main_flake_auto_quarantine`.
    pub main_flake_quarantine_ttl_hours: u64,
}

impl Default for FlakyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            quarantine_threshold: 2,
            window_hours: 24,
            quarantine_ttl_hours: 72,
            auto_resolve_passes: 15,
            languages_dir: None,
            custom_failure_prefixes: Vec::new(),
            main_flake_enabled: true,
            main_flake_batch_threshold: 2,
            main_flake_window_hours: 3,
            main_flake_retry_cooldown_secs: 180,
            main_flake_auto_quarantine: false,
            main_flake_quarantine_ttl_hours: 12,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtractedLogAudit {
    pub failed_tests: Vec<String>,
    pub quarantine_hits: Vec<String>,
    pub failed_stage: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlakyTestRecord {
    pub test_id: String,
    pub status: String,
    pub total_flakes: u64,
    pub quarantine_hits: u64,
    pub consecutive_clean_batches: u32,
    pub first_seen_at: UnixSecs,
    pub last_flake_at: UnixSecs,
    pub last_load1: f64,
    pub last_warmth: SlotWarmth,
    pub last_log_path: Option<String>,
    pub quarantined_at: Option<UnixSecs>,
    pub expires_at: Option<UnixSecs>,
    pub reason: Option<String>,
    #[serde(default, alias = "orca_notified_at")]
    pub plugin_notified_at: Option<UnixSecs>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainFlakeRecord {
    pub test_id: String,
    pub status: String,
    pub distinct_batches: usize,
    pub batch_ids: Vec<BatchId>,
    pub branches: Vec<String>,
    pub first_seen_at: UnixSecs,
    pub last_seen_at: UnixSecs,
    pub last_notified_count: usize,
    #[serde(default)]
    pub quarantined_until: Option<UnixSecs>,
    #[serde(default)]
    pub last_log_excerpt: Option<String>,
    #[serde(default)]
    pub last_log_path: Option<String>,
    #[serde(default)]
    pub resolved_reason: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakySummaryView {
    pub quarantined_count: usize,
    pub observed_count: usize,
    pub saved_retries: u64,
    pub quarantined_tests: Vec<String>,
    #[serde(default)]
    pub active_main_flakes: Vec<MainFlakeRecord>,
}

/// Selects a conservative greedy smallest-first subset of failed batches whose branch sets are
/// **pairwise disjoint** (err-safe lower bound: never overcounts overlapping batches).
///
/// Sorting smallest branch-count first guarantees that a single genuinely broken branch `A` failing
/// in `{A, B}` and then bisecting into `{A}` yields size `1` (never a false positive), whereas
/// `{A, B}` bisecting into `{A}` (FAIL) and `{B}` (FAIL) — or two unrelated batches `{A}` and `{C}` —
/// yields `2` pairwise-disjoint branch sets, proving the defect lives on `main`.
pub fn select_pairwise_disjoint_batches(
    attempts: &[(BatchId, Vec<String>)],
) -> Vec<(BatchId, Vec<String>)> {
    let mut normalized: Vec<(BatchId, Vec<String>)> = attempts
        .iter()
        .filter_map(|(bid, branches)| {
            let mut clean: Vec<String> = branches
                .iter()
                .map(|b| b.trim().to_owned())
                .filter(|b| !b.is_empty())
                .collect();
            clean.sort();
            clean.dedup();
            (!clean.is_empty()).then_some((*bid, clean))
        })
        .collect();

    // Deduplicate identical branch sets (e.g. retry on same batch or re-enqueue of same branch).
    normalized.sort_by(|a, b| a.1.len().cmp(&b.1.len()).then_with(|| a.0.cmp(&b.0)));

    let mut used_branches = BTreeSet::new();
    let mut picked = Vec::new();
    for (bid, branches) in normalized {
        if branches.iter().all(|b| !used_branches.contains(b)) {
            for b in &branches {
                used_branches.insert(b.clone());
            }
            picked.push((bid, branches));
        }
    }
    picked.sort_by_key(|(bid, _)| *bid);
    picked
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use tempfile::TempDir;

    #[test]
    fn all_nine_builtin_language_packs_parse_and_extract_cleanly() {
        let reg = LanguageRegistry::with_builtins();
        assert_eq!(reg.packs().len(), 9);

        let log = "\
▶ [locktender:stage] UI & Browser Suite
test page_lifecycle_races::two_panes_concurrent_undo ... FAILED <4.210s>
✗ slow test acme_store::offline_history_store::snapshot_at_64: 18.2s >= 10.0s
--- FAIL: TestDistributedLock/LeaseRenewal (0.18s)
FAILED tests/billing/test_stripe.py::TestWebhook::test_duplicate_delivery - AssertionError
rspec './spec/requests/orders_spec.rb[1:2:1]' # POST /orders retries idempotently
bin/rails test test/jobs/webhook_job_test.rb:19
FAIL  src/cart.test.ts > Cart > recalculates discount
  1) [chromium] › e2e/login.spec.ts:42:7 › Auth Flow › magic link login
com.acme.OrderServiceTest > shouldRetryIdempotently() FAILED
Failed MyCorp.Billing.StripeTests.HandlesWebhook [42 ms]
1) Tests\\Feature\\CheckoutTest::test_card_retry
mix test test/my_app/orders_test.exs:42
⚠ [locktender:quarantine-hit] live_sync_tests::columns::divider_drag
✗ [locktender:stage] UI & Browser Suite (42.10s)
";
        let out = reg.extract_log_audit(log);
        assert_eq!(
            out.failed_tests,
            vec![
                "page_lifecycle_races::two_panes_concurrent_undo",
                "acme_store::offline_history_store::snapshot_at_64",
                "TestDistributedLock/LeaseRenewal",
                "tests/billing/test_stripe.py::TestWebhook::test_duplicate_delivery",
                "spec/requests/orders_spec.rb[1:2:1]",
                "test/jobs/webhook_job_test.rb:19",
                "src/cart.test.ts > Cart > recalculates discount",
                "[chromium] › e2e/login.spec.ts › Auth Flow › magic link login",
                "com.acme.OrderServiceTest > shouldRetryIdempotently()",
                "MyCorp.Billing.StripeTests.HandlesWebhook",
                "Tests\\Feature\\CheckoutTest::test_card_retry",
                "test/my_app/orders_test.exs",
            ]
        );
        assert_eq!(
            out.quarantine_hits,
            vec!["live_sync_tests::columns::divider_drag"]
        );

        let mut aliases = BTreeMap::new();
        aliases.insert("Database integration".into(), "DB Suite".into());
        let reg_custom = reg.with_stage_config(
            vec!["✗ [locktender:stage] ".into(), "✗ [custom:gate] ".into()],
            aliases,
        );
        let infra = reg_custom
            .extract_log_audit("✗ [custom:gate] Database integration & migrations (1260.00s)\n");
        assert_eq!(infra.failed_tests, vec!["stage:DB Suite"]);
        assert!(!is_quarantinable_test_id(&infra.failed_tests[0]));
    }

    #[test]
    fn loads_custom_language_toml_from_disk_without_core_changes() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("zig.toml"),
            r#"
id = "zig"
name = "Zig (zig build test)"
extensions = [".zig"]

[[rules]]
description = "Zig test runner failure (`FAIL (ZigTest) src/ring_buffer.zig:88`)"
prefix = "FAIL (ZigTest) "
capture = "first_token"
strip_line_col = true
require_id_suffix = ".zig"
"#,
        )
        .unwrap();

        let reg = LanguageRegistry::from_config(Some(tmp.path()), &[]).unwrap();
        assert_eq!(reg.packs().len(), 10);
        let explained = reg.explain_log_matches("FAIL (ZigTest) src/ring_buffer.zig:88\n");
        assert_eq!(explained.len(), 1);
        assert_eq!(explained[0].language_id, "zig");
        assert_eq!(explained[0].test_id, "src/ring_buffer.zig");
    }

    #[test]
    fn blends_junit_xml_and_enforces_strict_defang_check() {
        let junit = r#"
<testsuites>
  <testsuite name="rspec" tests="2" failures="1" skipped="1">
    <testcase classname="spec.models.user_spec" name="validates_token">
      <failure message="boom"/>
    </testcase>
    <testcase classname="spec.unit.clock_spec" name="flaky_tick">
      <skipped type="locktender:quarantine" message="locktender:quarantine-hit"/>
    </testcase>
  </testsuite>
</testsuites>
"#;
        let blended =
            extract_audit_from_junit_and_log(Some(junit), "✗ [verify:agent] RSpec (4s)\n");
        assert_eq!(
            blended.failed_tests,
            vec!["spec.models.user_spec::validates_token"]
        );
        assert_eq!(
            blended.quarantine_hits,
            vec!["spec.unit.clock_spec::flaky_tick"]
        );

        let quarantined = vec!["spec/models/user_spec.rb".to_string()];
        let clean_diff = BTreeSet::from(["app/services/mailer.rb".to_string()]);
        assert_eq!(
            evaluate_defang_check(
                1,
                &["spec/models/user_spec.rb".to_string()],
                &quarantined,
                &clean_diff,
            ),
            DefangVerdict::Defanged {
                hits: vec!["spec/models/user_spec.rb".to_string()]
            }
        );

        let touched_diff = BTreeSet::from(["spec/models/user_spec.rb".to_string()]);
        assert_eq!(
            evaluate_defang_check(
                1,
                &["spec/models/user_spec.rb".to_string()],
                &quarantined,
                &touched_diff,
            ),
            DefangVerdict::Fail {
                exit_code: 1,
                blocking_failures: vec!["spec/models/user_spec.rb".to_string()]
            }
        );
    }

    #[test]
    fn pairwise_disjoint_main_flake_math_rejects_single_culprit_and_catches_trunk_defect() {
        // 1. Single broken branch `feat/bad` failing in batch #10 `{feat/bad, feat/good}` and
        //    its bisection leaf #11 `{feat/bad}` must yield only 1 disjoint batch (never main-flake!).
        let single_culprit = vec![
            (10, vec!["feat/bad".into(), "feat/good".into()]),
            (11, vec!["feat/bad".into()]),
        ];
        let picked_single = select_pairwise_disjoint_batches(&single_culprit);
        assert_eq!(picked_single.len(), 1);
        assert_eq!(picked_single[0].1, vec!["feat/bad"]);

        // 2. Trunk defect failing in batch #10 `{feat/a, feat/b}` and BOTH bisect leaves #11 `{feat/a}`
        //    and #12 `{feat/b}` yields 2 pairwise-disjoint branch sets!
        let trunk_defect = vec![
            (10, vec!["feat/a".into(), "feat/b".into()]),
            (11, vec!["feat/a".into()]),
            (12, vec!["feat/b".into()]),
        ];
        let picked_trunk = select_pairwise_disjoint_batches(&trunk_defect);
        assert_eq!(picked_trunk.len(), 2);
        assert_eq!(picked_trunk[0], (11, vec!["feat/a".into()]));
        assert_eq!(picked_trunk[1], (12, vec!["feat/b".into()]));

        // 3. Quiet/stress Rust `---- <test_id> stdout ----` block extracts test ID + panic excerpt,
        //    and `pr_touches_failing_test` distinguishes disjoint diffs from module-directory fixes.
        let stress_log = "\
✗ run 3/5 of suite::persistence_history: persistence_history::concurrency::nodes_starting_together_seed_once
---- persistence_history::concurrency::nodes_starting_together_seed_once stdout ----
thread 'persistence_history::concurrency::nodes_starting_together_seed_once' panicked at tests/persistence_history/support.rs:46:10:
called `Result::unwrap()` on an `Err` value: DatabaseLocked
";
        let audit = extract_audit_from_junit_and_log(None, stress_log);
        let tid = "persistence_history::concurrency::nodes_starting_together_seed_once";
        assert_eq!(audit.failed_tests, vec![tid]);
        let excerpt = extract_test_log_excerpt(stress_log, tid).unwrap();
        assert!(excerpt.contains("DatabaseLocked"));

        let unrelated = BTreeSet::from(["crates/desktop/src/blob_cache.rs".into()]);
        assert!(!pr_touches_failing_test(tid, &unrelated));

        let module_fix = BTreeSet::from(["crates/app/tests/persistence_history/support.rs".into()]);
        assert!(pr_touches_failing_test(tid, &module_fix));
    }

    #[test]
    fn defang_rejects_substring_matches_and_blocks_mixed_build_or_suite_aborts() {
        let clean_diff = BTreeSet::from(["src/unrelated.go".to_string()]);

        // 1. Substring quarantine entry `test_login` MUST NOT defang `test_login_admin` or `auth::test_login`!
        let q_exact = vec!["test_login".to_string(), "e2e::flaky_*".to_string()];
        assert!(matches!(
            evaluate_defang_check(1, &["test_login_admin".to_string()], &q_exact, &clean_diff),
            DefangVerdict::Fail { .. }
        ));
        assert!(matches!(
            evaluate_defang_check(1, &["auth::test_login".to_string()], &q_exact, &clean_diff),
            DefangVerdict::Fail { .. }
        ));
        // Explicit trailing `*` prefix wildcard and exact match DO defang cleanly:
        assert_eq!(
            evaluate_defang_check(
                1,
                &["test_login".to_string(), "e2e::flaky_clock".to_string()],
                &q_exact,
                &clean_diff
            ),
            DefangVerdict::Defanged {
                hits: vec!["test_login".to_string(), "e2e::flaky_clock".to_string()]
            }
        );

        // 2. Go mixed run: 1 quarantined test fails AND another package has `[build failed]` -> MUST FAIL!
        let go_mixed_log = "\
--- FAIL: TestFlakyClock (0.04s)
FAIL\texample.com/pkg/clock\t0.051s
# example.com/pkg/billing
pkg/billing/charge.go:19:2: undefined: BrokenSymbol
FAIL\texample.com/pkg/billing [build failed]
";
        let go_audit = extract_audit_from_junit_and_log(None, go_mixed_log);
        assert!(
            go_audit
                .failed_tests
                .contains(&"TestFlakyClock".to_string())
        );
        assert!(
            go_audit
                .failed_tests
                .contains(&STAGE_BUILD_OR_SUITE_ABORT.to_string())
        );
        assert!(matches!(
            evaluate_defang_check(
                2,
                &go_audit.failed_tests,
                &["TestFlakyClock".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 3. JS/Jest mixed run: 1 quarantined test fails AND another test suite fails to compile -> MUST FAIL!
        let js_mixed_log = "\
FAIL  src/flaky.test.ts > Clock > retries tick
FAIL  src/broken.test.ts
  ● Test suite failed to run
    SyntaxError: Cannot use import statement outside a module
";
        let js_audit = extract_audit_from_junit_and_log(None, js_mixed_log);
        assert!(matches!(
            evaluate_defang_check(
                1,
                &js_audit.failed_tests,
                &["src/flaky.test.ts > Clock > retries tick".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 4. Multi-stage gate: Stage 1 has 1 quarantined test failure, Stage 2 fails with 0 test IDs -> MUST FAIL!
        let multi_stage_log = "\
▶ [locktender:stage] Unit Tests
--- FAIL: TestFlakyClock (0.04s)
FAIL\texample.com/pkg/clock\t0.051s
✗ [locktender:stage] Unit Tests (1.2s)
▶ [locktender:stage] Lint & Typecheck
error: unused variable
✗ [locktender:stage] Lint & Typecheck (0.8s)
";
        let stage_audit = extract_audit_from_junit_and_log(None, multi_stage_log);
        assert!(matches!(
            evaluate_defang_check(
                1,
                &stage_audit.failed_tests,
                &["TestFlakyClock".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 5. JUnit XML with a suite-level `errors="1"` (collection/setup crash without `<testcase>`) + 1 quarantined test -> MUST FAIL!
        let junit_mixed = r#"
<testsuites>
  <testsuite name="ok_suite" tests="1" failures="1" errors="0">
    <testcase classname="pkg.clock" name="TestFlakyClock"><failure message="flake"/></testcase>
  </testsuite>
  <testsuite name="broken_import" tests="0" failures="0" errors="1">
    <error message="ImportError"/>
  </testsuite>
</testsuites>
"#;
        let junit_audit = extract_audit_from_junit_and_log(Some(junit_mixed), "");
        assert!(matches!(
            evaluate_defang_check(
                1,
                &junit_audit.failed_tests,
                &["pkg.clock::TestFlakyClock".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 6. PHPUnit nested `<testsuite>` tags rolling up the SAME single failure MUST NOT double-count!
        let phpunit_nested = r#"
<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="All" tests="2" assertions="2" errors="0" failures="1">
    <testsuite name="Unit" tests="2" assertions="2" errors="0" failures="1">
      <testcase name="testFlakyToken" classname="Tests.Unit.AuthTest">
        <failure type="PHPUnit\Framework\AssertionFailedError">flake</failure>
      </testcase>
      <testcase name="testOk" classname="Tests.Unit.AuthTest"/>
    </testsuite>
  </testsuite>
</testsuites>
"#;
        let php_audit = extract_audit_from_junit_and_log(Some(phpunit_nested), "");
        assert_eq!(
            php_audit.failed_tests,
            vec!["Tests.Unit.AuthTest::testFlakyToken"]
        );
        assert_eq!(
            evaluate_defang_check(
                1,
                &php_audit.failed_tests,
                &["Tests.Unit.AuthTest::testFlakyToken".to_string()],
                &clean_diff
            ),
            DefangVerdict::Defanged {
                hits: vec!["Tests.Unit.AuthTest::testFlakyToken".to_string()]
            }
        );

        // 7. Go `panic: test timed out` alongside a quarantined test MUST FAIL!
        let go_timeout_log = "\
--- FAIL: TestFlakyClock (0.04s)
panic: test timed out after 10m0s
running tests:
\tTestDeadlock (9m59s)
FAIL\texample.com/pkg/clock\t600.012s
";
        let go_to_audit = extract_audit_from_junit_and_log(None, go_timeout_log);
        assert!(matches!(
            evaluate_defang_check(
                2,
                &go_to_audit.failed_tests,
                &["TestFlakyClock".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 8. Rust stack overflow abort (no `test result:` line) alongside a quarantined test MUST FAIL!
        let rust_overflow_log = "\
test flaky::clock_tick ... FAILED
thread 'worker::deep_recursion' has overflowed its stack
fatal runtime error: stack overflow
error: test failed, to rerun pass `--lib`
";
        let rust_ov_audit = extract_audit_from_junit_and_log(None, rust_overflow_log);
        assert!(matches!(
            evaluate_defang_check(
                101,
                &rust_ov_audit.failed_tests,
                &["flaky::clock_tick".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 9. Ruby example-level IDs: quarantining example [1:1] MUST NOT defang failing example [1:2] in the same file!
        let ruby_log = "\
rspec './spec/models/user_spec.rb[1:1]' # User flaky timing
rspec './spec/models/user_spec.rb[1:2]' # User enforces password
";
        let ruby_audit = extract_audit_from_junit_and_log(None, ruby_log);
        assert_eq!(
            ruby_audit.failed_tests,
            vec![
                "spec/models/user_spec.rb[1:1]",
                "spec/models/user_spec.rb[1:2]"
            ]
        );
        assert!(matches!(
            evaluate_defang_check(
                1,
                &ruby_audit.failed_tests,
                &["spec/models/user_spec.rb[1:1]".to_string()],
                &clean_diff
            ),
            DefangVerdict::Fail { .. }
        ));

        // 10. `✗ Typecheck` stage failure alongside a quarantined test in JUnit from a DIFFERENT suite
        //     (`unit`) MUST FAIL (never allow JUnit from suite A to mask failed stage B!).
        let junit_flaky = r#"
<testsuite name="unit" tests="1" failures="1">
  <testcase classname="pkg.flaky" name="test_clock"><failure message="flake"/></testcase>
</testsuite>
"#;
        let typecheck_plus_junit =
            extract_audit_from_junit_and_log(Some(junit_flaky), "✗ Typecheck (1.4s)\n");
        assert!(
            matches!(
                evaluate_defang_check(
                    1,
                    &typecheck_plus_junit.failed_tests,
                    &["pkg.flaky::test_clock".to_string()],
                    &clean_diff
                ),
                DefangVerdict::Fail { .. }
            ),
            "failed Typecheck stage must NOT be masked by JUnit from `unit` suite: {:?}",
            typecheck_plus_junit.failed_tests
        );

        // 11. Raw `tsc` error without any stage marker alongside a quarantined JUnit test MUST FAIL!
        let tsc_log = "src/api/client.ts(42,10): error TS2345: Argument of type 'string' is not assignable to parameter of type 'number'.\n";
        let tsc_audit = extract_audit_from_junit_and_log(Some(junit_flaky), tsc_log);
        assert!(
            matches!(
                evaluate_defang_check(
                    2,
                    &tsc_audit.failed_tests,
                    &["pkg.flaky::test_clock".to_string()],
                    &clean_diff
                ),
                DefangVerdict::Fail { .. }
            ),
            "raw tsc error must block defang: {:?}",
            tsc_audit.failed_tests
        );

        // 12. Rust test binary exiting `exit status: 1` WITHOUT a `test result:` summary line
        //     alongside a quarantined test MUST FAIL, while a normal `test result: FAILED` run still defangs!
        let rust_abort_no_summary = "\
Running unittests src/lib.rs (target/debug/deps/app-1234)
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored
Running tests/integration.rs (target/debug/deps/integration-5678)
error: test failed, to rerun pass `--test integration`
Caused by:
  process didn't exit successfully: `/target/debug/deps/integration-5678` (exit status: 1)
";
        let rust_no_sum_audit = extract_audit_from_junit_and_log(None, rust_abort_no_summary);
        assert!(
            matches!(
                evaluate_defang_check(
                    101,
                    &rust_no_sum_audit.failed_tests,
                    &["flaky::clock_tick".to_string()],
                    &clean_diff
                ),
                DefangVerdict::Fail { .. }
            ),
            "Rust test binary crash without `test result:` must block defang: {:?}",
            rust_no_sum_audit.failed_tests
        );

        // Positive control: normal single-binary Rust quarantined failure WITH `test result:` STILL defangs!
        let rust_normal_flaky = "\
Running unittests src/lib.rs (target/debug/deps/app-1234)
test flaky::clock_tick ... FAILED
test result: FAILED. 10 passed; 1 failed; 0 ignored
error: test failed, to rerun pass `--lib`
";
        let rust_ok_audit = extract_audit_from_junit_and_log(None, rust_normal_flaky);
        assert_eq!(
            evaluate_defang_check(
                101,
                &rust_ok_audit.failed_tests,
                &["flaky::clock_tick".to_string()],
                &clean_diff
            ),
            DefangVerdict::Defanged {
                hits: vec!["flaky::clock_tick".to_string()]
            }
        );
    }

    fn defangs(log: &str) -> bool {
        let audit = extract_audit_from_junit_and_log(None, log);
        matches!(
            evaluate_defang_check(
                101,
                &audit.failed_tests,
                &["flaky::clock_tick".to_string()],
                &BTreeSet::new()
            ),
            DefangVerdict::Defanged { .. }
        )
    }

    #[test]
    fn rust_second_binary_without_summary_blocks_defang_with_absolute_target_dir() {
        // Absolute CARGO_TARGET_DIR: integration `Running` line has neither ` (target/` nor `unittests `.
        let verbose = "\
     Running unittests src/lib.rs (/build/cache/target/debug/deps/app-1234)

running 2 tests
test flaky::clock_tick ... FAILED
test ok::one ... ok

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

     Running tests/integration.rs (/build/cache/target/debug/deps/integration-5678)

running 1 test
test integration::real_bug ... FAILED
error: test failed, to rerun pass `--test integration`

Caused by:
  process didn't exit successfully: `/build/cache/target/debug/deps/integration-5678` (exit status: 1)
";
        assert!(!defangs(verbose));

        // `cargo test -q`: no `Running` lines at all, only libtest `running N tests` headers.
        let quiet = "\
running 2 tests
F.
failures:

---- flaky::clock_tick stdout ----
thread 'flaky::clock_tick' panicked at src/lib.rs:3:5

failures:
    flaky::clock_tick

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s


running 1 test
F
---- integration::real_bug stdout ----
error: test failed, to rerun pass `--test integration`
";
        assert!(!defangs(quiet));

        // Failure line is the last thing in the log (binary killed, no summary, no exit line).
        assert!(!defangs(
            "running 1 test\ntest flaky::clock_tick ... FAILED\n"
        ));

        // Positive controls: every binary summarized -> quarantined failure still defangs.
        let quiet_ok = "\
running 2 tests
F.
---- flaky::clock_tick stdout ----
test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

running 3 tests
...
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
error: test failed, to rerun pass `--lib`
";
        assert!(defangs(quiet_ok));
    }

    #[test]
    fn test_output_running_line_is_not_a_cargo_binary_boundary() {
        // Quarantined test's captured stdout prints `Running migrations...` between its FAILED
        // line and the binary's `test result:` summary: must not count as a new binary.
        let verbose = "\
   Compiling app v0.1.0 (/work/app)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 1.02s
     Running unittests src/lib.rs (/build/cache/target/debug/deps/app-1234)

running 2 tests
test flaky::clock_tick ... FAILED
test ok::one ... ok

failures:

---- flaky::clock_tick stdout ----
Running migrations...
Running 3 seeders (fast)
thread 'flaky::clock_tick' panicked at src/lib.rs:3:5

failures:
    flaky::clock_tick

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

error: test failed, to rerun pass `--lib`
";
        assert!(defangs(verbose));
        let quiet = verbose.replace(
            "     Running unittests src/lib.rs (/build/cache/target/debug/deps/app-1234)\n",
            "",
        );
        assert!(defangs(&quiet));

        // Real cargo headers (unittests, integration, Doc-tests) are still binary boundaries.
        let real_boundary = "\
     Running unittests src/lib.rs (target/debug/deps/app-1234)
running 1 test
test flaky::clock_tick ... FAILED
   Doc-tests app
";
        assert!(!defangs(real_boundary));
    }

    #[test]
    fn no_fail_fast_crashed_binary_without_failure_lines_blocks_defang() {
        // `cargo test --no-fail-fast`: integration binary dies (process::exit / abort in harness)
        // with no libtest failure lines; cargo's stderr lands after the next binary's `ok` summary.
        let log = "\
     Running unittests src/lib.rs (/build/target/debug/deps/app-1234)

running 1 test
test flaky::clock_tick ... FAILED

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

     Running tests/integration.rs (/build/target/debug/deps/integration-5678)

running 4 tests
     Running tests/zz.rs (/build/target/debug/deps/zz-9999)

running 2 tests
..
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

error: test failed, to rerun pass `--lib`
error: test failed, to rerun pass `--test integration`

Caused by:
  process didn't exit successfully: `/build/target/debug/deps/integration-5678` (exit status: 1)
error: 2 targets failed:
    `--lib`
    `--test integration`
";
        assert!(!defangs(log));
        // Only the cargo summary survives (per-target stderr lines filtered by the CI wrapper).
        let summary_only: String = log
            .lines()
            .filter(|l| !l.starts_with("error: test failed") && !l.contains("didn't exit"))
            .map(|l| format!("{l}\n"))
            .collect();
        assert!(!defangs(&summary_only));

        // Positive control: one failed target, explained by its FAILED summary.
        let ok = "\
     Running unittests src/lib.rs (/build/target/debug/deps/app-1234)
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
     Running tests/zz.rs (/build/target/debug/deps/zz-9999)
running 2 tests
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
error: test failed, to rerun pass `--lib`
error: 1 target failed:
    `--lib`
";
        assert!(defangs(ok));
    }

    #[test]
    fn parenthesized_stage_names_round_trip_and_custom_start_prefixes_apply() {
        let log = "\
▶ [locktender:stage] Rust Tests (workspace)
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
✗ [locktender:stage] Rust Tests (workspace) (12.3s)
";
        assert!(defangs(log));
        let audit = extract_audit_from_junit_and_log(None, log);
        assert_eq!(
            audit.failed_stage.as_deref(),
            Some("Rust Tests (workspace)")
        );

        // A version in parentheses is part of the stage name, not a duration.
        let versioned = "\
▶ [locktender:stage] Python Tests (3.12)
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
✗ [locktender:stage] Python Tests (3.12) (12.3s)
";
        assert!(defangs(versioned));
        let audit = extract_audit_from_junit_and_log(None, versioned);
        assert_eq!(audit.failed_stage.as_deref(), Some("Python Tests (3.12)"));

        // Custom `stage_start_prefixes` (no `▶`) open the stage the configured fail prefix closes.
        let custom = "\
==> Unit Tests
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
!! FAILED Unit Tests (1.2s)
";
        let reg = |start: Vec<String>| {
            LanguageRegistry::with_builtins()
                .with_stage_config(vec!["!! FAILED ".into()], Default::default())
                .with_stage_start_prefixes(start)
        };
        let defangs_with = |r: &LanguageRegistry| {
            let audit = extract_audit_with_registry(None, custom, r);
            matches!(
                evaluate_defang_check(
                    101,
                    &audit.failed_tests,
                    &["flaky::clock_tick".to_string()],
                    &BTreeSet::new()
                ),
                DefangVerdict::Defanged { .. }
            )
        };
        assert!(defangs_with(&reg(vec!["==> ".into()])));
        assert!(!defangs_with(&reg(Vec::new())));
    }

    #[test]
    fn failed_stage_marker_without_matching_stage_start_blocks_defang() {
        // Quarantined failure then `✗ Lint` with no `▶` in between: Lint is not explained by it.
        let log = "\
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
✗ Lint
";
        let audit = extract_audit_from_junit_and_log(None, log);
        assert!(
            audit
                .failed_tests
                .iter()
                .any(|t| t.eq_ignore_ascii_case("stage:lint")),
            "{:?}",
            audit.failed_tests
        );
        assert!(!defangs(log));

        // Same stage opened by `▶` and failed by `✗` -> explained by the quarantined failure.
        let same = "\
▶ [locktender:stage] Unit Tests
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
✗ [locktender:stage] Unit Tests (1.2s)
";
        assert!(defangs(same));

        // Different stage name than the one opened -> fail closed.
        let other = "\
▶ [locktender:stage] Unit Tests
running 1 test
test flaky::clock_tick ... FAILED
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
✗ Lint (0.3s)
";
        assert!(!defangs(other));
    }
}
