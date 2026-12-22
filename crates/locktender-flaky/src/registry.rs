//! Declarative TOML Language Pack registry (`crates/locktender-flaky/languages/*.toml` + dynamic `languages_dir`).
//!
//! Lets operators see every supported language as an individual `.toml` file and add brand-new
//! languages or internal test runners by dropping a `<lang>.toml` file into `languages_dir`
//! without touching Rust code or recompiling `locktender`.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::builtin::BUILTIN_LANGUAGE_TOMLS;
use crate::{ExtractedLogAudit, push_unique, shorten_stage_name_with_aliases};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleCaptureMode {
    #[default]
    FirstToken,
    BeforeSplit,
    Full,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LanguageFailureRule {
    pub description: Option<String>,
    pub prefix: Option<String>,
    pub suffix: Option<String>,
    pub require_numbered_list: bool,
    pub strip_numbered_list: bool,
    pub split_on: Option<String>,
    pub rhs_starts_with: Option<String>,
    pub require_all_contains: Vec<String>,
    pub require_any_contains: Vec<String>,
    pub require_id_suffix: Option<String>,
    pub capture: RuleCaptureMode,
    pub segment_delimiter: Option<String>,
    pub strip_quotes: bool,
    pub strip_dot_slash: bool,
    pub strip_bracket_index: bool,
    pub strip_line_col: bool,
    pub trim_trailing_chars: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LanguagePack {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub extensions: Vec<String>,
    #[serde(default)]
    pub junit_hint: Option<String>,
    #[serde(default)]
    pub rules: Vec<LanguageFailureRule>,
    #[serde(skip)]
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LanguageFailureMatch {
    pub line_number: usize,
    pub language_id: String,
    pub rule_description: String,
    pub test_id: String,
}

pub fn strip_line_col_suffix(token: &str) -> String {
    // Converts `tests/login.spec.ts:14:5` -> `tests/login.spec.ts` so line shifts never break quarantine IDs.
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() >= 3
        && parts[parts.len() - 1].bytes().all(|b| b.is_ascii_digit())
        && parts[parts.len() - 2].bytes().all(|b| b.is_ascii_digit())
    {
        parts[..parts.len() - 2].join(":")
    } else if parts.len() == 2 && parts[1].bytes().all(|b| b.is_ascii_digit()) {
        parts[0].to_owned()
    } else {
        token.to_owned()
    }
}

impl LanguageFailureRule {
    fn normalize_segment(&self, raw: &str) -> String {
        let mut s = raw.trim();
        if self.strip_quotes {
            s = s.trim_matches(['\'', '"']);
        }
        if let Some(ref chars) = self.trim_trailing_chars {
            let pat: Vec<char> = chars.chars().collect();
            s = s.trim_end_matches(pat.as_slice());
        }
        if self.strip_dot_slash {
            s = s.strip_prefix("./").unwrap_or(s);
        }
        if self.strip_bracket_index {
            s = s.split('[').next().unwrap_or(s);
        }
        if self.strip_line_col {
            strip_line_col_suffix(s)
        } else {
            s.to_owned()
        }
    }

    pub fn try_extract(&self, raw_line: &str) -> Option<String> {
        let mut work = raw_line.trim();
        if work.is_empty() {
            return None;
        }

        let numbered = work
            .split_once(") ")
            .filter(|(num, _)| !num.is_empty() && num.bytes().all(|b| b.is_ascii_digit()));
        if self.require_numbered_list && numbered.is_none() {
            return None;
        }
        if self.strip_numbered_list
            && let Some((_, rest)) = numbered
        {
            work = rest.trim_start();
        }

        if let Some(ref pfx) = self.prefix {
            work = work.strip_prefix(pfx.as_str())?.trim_start();
        }
        if let Some(ref sfx) = self.suffix {
            work = work.strip_suffix(sfx.as_str())?.trim_end();
        }

        if let Some(ref sep) = self.split_on {
            let (lhs, rhs) = work.split_once(sep.as_str())?;
            if let Some(ref req_rhs) = self.rhs_starts_with
                && !rhs.trim_start().starts_with(req_rhs.as_str())
            {
                return None;
            }
            work = lhs.trim();
        } else if self.capture == RuleCaptureMode::FirstToken {
            work = work.split_whitespace().next()?;
        } else {
            work = work.trim();
        }

        if !self
            .require_all_contains
            .iter()
            .all(|needle| work.contains(needle.as_str()))
        {
            return None;
        }
        if !self.require_any_contains.is_empty()
            && !self
                .require_any_contains
                .iter()
                .any(|needle| work.contains(needle.as_str()))
        {
            return None;
        }

        let normalized = if let Some(ref delim) = self.segment_delimiter {
            work.split(delim.as_str())
                .map(|seg| self.normalize_segment(seg))
                .collect::<Vec<_>>()
                .join(delim.as_str())
        } else {
            self.normalize_segment(work)
        };

        if let Some(ref id_sfx) = self.require_id_suffix
            && !normalized.ends_with(id_sfx.as_str())
        {
            return None;
        }

        if normalized.is_empty() {
            None
        } else {
            Some(normalized)
        }
    }
}

#[derive(Debug, Clone)]
pub struct LanguageRegistry {
    packs: Vec<LanguagePack>,
    stage_start_prefixes: Vec<String>,
    stage_fail_prefixes: Vec<String>,
    stage_aliases: BTreeMap<String, String>,
}

impl Default for LanguageRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl LanguageRegistry {
    pub fn with_builtins() -> Self {
        let mut packs = Vec::with_capacity(BUILTIN_LANGUAGE_TOMLS.len());
        for (src_label, raw_toml) in BUILTIN_LANGUAGE_TOMLS {
            let mut pack: LanguagePack = toml::from_str(raw_toml)
                .unwrap_or_else(|e| panic!("invalid embedded language TOML `{src_label}`: {e}"));
            pack.source = format!("builtin:{src_label}");
            packs.push(pack);
        }
        Self {
            packs,
            stage_start_prefixes: vec!["▶ [locktender:stage] ".into()],
            stage_fail_prefixes: vec!["✗ [locktender:stage] ".into()],
            stage_aliases: BTreeMap::new(),
        }
    }

    /// Configured stage-start markers (`[telemetry] stage_start_prefixes`); empty keeps defaults.
    pub fn with_stage_start_prefixes(mut self, stage_start_prefixes: Vec<String>) -> Self {
        if !stage_start_prefixes.is_empty() {
            self.stage_start_prefixes = stage_start_prefixes;
        }
        self
    }

    pub fn with_stage_config(
        mut self,
        stage_fail_prefixes: Vec<String>,
        stage_aliases: BTreeMap<String, String>,
    ) -> Self {
        if !stage_fail_prefixes.is_empty() {
            self.stage_fail_prefixes = stage_fail_prefixes;
        }
        self.stage_aliases = stage_aliases;
        self
    }

    pub fn from_config(
        languages_dir: Option<&Path>,
        custom_prefixes: &[String],
    ) -> Result<Self, String> {
        let mut reg = Self::with_builtins();
        if let Some(dir) = languages_dir
            && dir.exists()
        {
            reg.load_dir(dir)?;
        }
        reg.append_custom_prefixes(custom_prefixes);
        Ok(reg)
    }

    /// Loads or overrides `<lang>.toml` definitions from disk at runtime (zero Rust recompilation).
    /// If a file shares an `id` with a built-in pack, it replaces that pack cleanly; otherwise it appends.
    pub fn load_dir(&mut self, dir: &Path) -> Result<usize, String> {
        let entries = std::fs::read_dir(dir)
            .map_err(|e| format!("failed to read languages_dir `{}`: {e}", dir.display()))?;
        let mut paths: Vec<_> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("toml"))
            .collect();
        paths.sort();

        let mut loaded = 0usize;
        for path in paths {
            let raw = std::fs::read_to_string(&path)
                .map_err(|e| format!("failed to read `{}`: {e}", path.display()))?;
            let mut pack: LanguagePack = toml::from_str(&raw)
                .map_err(|e| format!("invalid language pack `{}`: {e}", path.display()))?;
            pack.source = format!("file:{}", path.display());
            if let Some(existing) = self.packs.iter_mut().find(|p| p.id == pack.id) {
                *existing = pack;
            } else {
                self.packs.push(pack);
            }
            loaded += 1;
        }
        Ok(loaded)
    }

    pub fn append_custom_prefixes(&mut self, custom_prefixes: &[String]) {
        let rules: Vec<LanguageFailureRule> = custom_prefixes
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(|pfx| LanguageFailureRule {
                description: Some(format!("custom prefix `{pfx}`")),
                prefix: Some(pfx.to_owned()),
                capture: RuleCaptureMode::FirstToken,
                strip_quotes: true,
                strip_dot_slash: true,
                strip_line_col: true,
                trim_trailing_chars: Some(":,;".into()),
                ..LanguageFailureRule::default()
            })
            .collect();
        if !rules.is_empty() {
            // Prepend custom rules so user overrides match before built-in heuristics.
            self.packs.insert(
                0,
                LanguagePack {
                    id: "custom_prefixes".into(),
                    name: "Custom `[flaky] custom_failure_prefixes`".into(),
                    extensions: Vec::new(),
                    junit_hint: None,
                    rules,
                    source: "config:locktender.toml".into(),
                },
            );
        }
    }

    pub fn packs(&self) -> &[LanguagePack] {
        &self.packs
    }

    /// Explains every line match across all loaded language packs (powers `locktender languages parse --log`).
    pub fn explain_log_matches(&self, log_text: &str) -> Vec<LanguageFailureMatch> {
        let mut matches = Vec::new();
        for (idx, raw_line) in log_text.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() || line.contains("[locktender:quarantine-hit]") {
                continue;
            }
            'pack_search: for pack in &self.packs {
                for rule in &pack.rules {
                    if let Some(test_id) = rule.try_extract(line) {
                        matches.push(LanguageFailureMatch {
                            line_number: idx + 1,
                            language_id: pack.id.clone(),
                            rule_description: rule
                                .description
                                .clone()
                                .unwrap_or_else(|| pack.name.clone()),
                            test_id,
                        });
                        break 'pack_search;
                    }
                }
            }
        }
        matches
    }

    pub fn extract_log_audit(&self, log_text: &str) -> ExtractedLogAudit {
        let mut failed_tests = Vec::new();
        let mut quarantine_hits = Vec::new();
        let mut failed_stage: Option<String> = None;
        let mut stage_extracted_failures: usize = 0;
        let mut go_pending_pkg_test_failures: usize = 0;
        let mut rust_declared_failed_total: usize = 0;
        let mut rust_extracted_ids = Vec::new();
        let mut rust_binary_saw_test_result = false;
        // `test result: FAILED.` summaries vs. targets cargo reports as failed (per-target
        // `error: test failed, to rerun pass ...` lines or the final `error: N targets failed:`
        // with `--no-fail-fast`). More failed targets than FAILED summaries means some binary died
        // without libtest failure lines, independent of stdout/stderr interleaving.
        let mut rust_failed_summaries: usize = 0;
        let mut rust_test_failed_lines: usize = 0;
        let mut cargo_failed_targets: usize = 0;
        // A libtest failure line was extracted for the current binary and its `test result:`
        // summary has not been seen yet. Any binary boundary (`Running ...` in any path form, or
        // libtest's own `running N tests` header, which `cargo test -q` still prints) or end of log
        // while this is set means the binary died before summarizing -> fail closed.
        let mut rust_failure_pending_summary = false;
        // Logs without any cargo/libtest binary header (excerpts, custom stress runners) carry no
        // per-binary structure to check, so the pending-summary rule only applies after a header.
        let mut saw_rust_binary_header = false;
        // Name of the stage opened by the last `▶ ` marker (None = unknown / closed).
        let mut current_stage: Option<String> = None;
        let mut saw_unquarantinable_abort = false;

        for raw_line in log_text.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }

            // Reset per-stage test counter when a new stage begins (configured start prefixes,
            // then any generic `▶ [tag] Name` marker).
            let stage_start = self
                .stage_start_prefixes
                .iter()
                .filter(|p| !p.is_empty())
                .find_map(|p| line.strip_prefix(p.as_str()))
                .or_else(|| {
                    line.strip_prefix("▶ ").map(|rest| {
                        rest.strip_prefix('[')
                            .and_then(|s| s.split_once("] "))
                            .map_or(rest, |(_, r)| r)
                    })
                });
            if let Some(name) = stage_start {
                stage_extracted_failures = 0;
                let name = strip_trailing_duration(name);
                current_stage = (!name.is_empty()).then(|| name.to_owned());
            }
            if is_cargo_binary_header(line) || is_libtest_running_header(line) {
                saw_rust_binary_header = true;
                if rust_failure_pending_summary {
                    saw_unquarantinable_abort = true;
                }
                rust_failure_pending_summary = false;
                rust_binary_saw_test_result = false;
            }
            if line.starts_with("test result: ") {
                if line.starts_with("test result: FAILED.") {
                    rust_failed_summaries += 1;
                }
                rust_binary_saw_test_result = true;
                rust_failure_pending_summary = false;
            }

            // 1. Universal quarantine defang marker (`⚠ [locktender:quarantine-hit] <test_id>`).
            if let Some((_, after)) = line.split_once("[locktender:quarantine-hit]") {
                let id = after
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .trim_end_matches([':', ',', ';'])
                    .to_owned();
                push_unique(&mut quarantine_hits, id);
                continue;
            }

            // 1b. Unquarantinable build / suite-load / collection / sanitizer / Go / Rust / tsc aborts:
            // Even if another test in the same run is quarantined, these markers prove the suite did
            // NOT execute cleanly to completion and MUST block defanging!
            if is_unquarantinable_build_or_suite_abort_line(raw_line, line) {
                saw_unquarantinable_abort = true;
            }
            if line.contains("process didn't exit successfully:")
                && (!rust_binary_saw_test_result
                    || line.contains("signal:")
                    || line.contains("SIG"))
            {
                // A Rust test binary exited non-zero without printing `test result:` (e.g. exit(1)
                // inside test harness/static init, abort, or stack overflow) -> never defang!
                saw_unquarantinable_abort = true;
            }
            if line.starts_with("error: test failed") {
                rust_test_failed_lines += 1;
                if !rust_binary_saw_test_result {
                    saw_unquarantinable_abort = true;
                }
            }
            if let Some(n) = parse_cargo_failed_targets(line) {
                cargo_failed_targets = cargo_failed_targets.max(n);
            }
            if is_go_package_summary_line(raw_line) {
                if raw_line.starts_with("FAIL") && go_pending_pkg_test_failures == 0 {
                    saw_unquarantinable_abort = true;
                }
                go_pending_pkg_test_failures = 0;
            }
            if let Some(n) = parse_rust_libtest_failed_count(line) {
                rust_declared_failed_total = rust_declared_failed_total.saturating_add(n);
            }

            // 2. Declarative language packs (`crates/locktender-flaky/languages/*.toml` + custom `languages_dir`).
            let mut matched_lang = false;
            'pack_loop: for pack in &self.packs {
                for rule in &pack.rules {
                    if let Some(test_id) = rule.try_extract(line) {
                        stage_extracted_failures += 1;
                        if pack.id == "go" {
                            go_pending_pkg_test_failures += 1;
                        } else if pack.id == "rust" {
                            push_unique(&mut rust_extracted_ids, test_id.clone());
                            if saw_rust_binary_header && !line.starts_with("✗ ") {
                                rust_failure_pending_summary = true;
                            }
                        }
                        push_unique(&mut failed_tests, test_id);
                        matched_lang = true;
                        break 'pack_loop;
                    }
                }
            }
            if matched_lang {
                continue;
            }

            // 3. Stage failure marker (`✗ [locktender:stage] <Stage Name> (12.3s)`, configured prefixes,
            //    or standalone `✗ <Stage>` lines not already claimed by a language test pack).
            let mut matched_stage_fail = false;
            for pfx in &self.stage_fail_prefixes {
                if !pfx.is_empty()
                    && let Some(rest) = line.strip_prefix(pfx.as_str())
                {
                    let base = strip_trailing_duration(rest).to_owned();
                    if !base.is_empty() {
                        // If THIS failing stage yielded zero parsed test IDs (e.g. a build, lint,
                        // typecheck, or crashed suite stage after an earlier stage had a quarantined
                        // test failure), record `stage:<short>` unconditionally so defang fails closed!
                        if !failures_belong_to_stage(
                            stage_extracted_failures,
                            &current_stage,
                            &base,
                        ) {
                            push_unique(
                                &mut failed_tests,
                                format!(
                                    "stage:{}",
                                    shorten_stage_name_with_aliases(&base, &self.stage_aliases)
                                ),
                            );
                        }
                        failed_stage = Some(base);
                    }
                    stage_extracted_failures = 0;
                    current_stage = None;
                    matched_stage_fail = true;
                    break;
                }
            }
            if !matched_stage_fail && let Some(rest) = line.strip_prefix("✗ ") {
                let rest = rest.trim();
                // Ignore indented or bracketed runner markers already handled elsewhere unless it's a
                // concise non-test stage summary (e.g. `✗ Typecheck`, `✗ Lint`, `✗ Build (3.2s)`).
                let cleaned = if let Some(after_bracket) = rest
                    .strip_prefix('[')
                    .and_then(|s| s.split_once("] "))
                    .map(|(_, r)| r.trim())
                {
                    after_bracket
                } else {
                    rest
                };
                let base = strip_trailing_duration(cleaned).to_owned();
                if !base.is_empty()
                    && !base.contains(" > ")
                    && !base.contains(" › ")
                    && !base.contains("::")
                    && !base.starts_with("run ")
                {
                    if !failures_belong_to_stage(stage_extracted_failures, &current_stage, &base) {
                        push_unique(
                            &mut failed_tests,
                            format!(
                                "stage:{}",
                                shorten_stage_name_with_aliases(&base, &self.stage_aliases)
                            ),
                        );
                    }
                    failed_stage = Some(base);
                    stage_extracted_failures = 0;
                    current_stage = None;
                    matched_stage_fail = true;
                }
            }
            if matched_stage_fail {
                continue;
            }

            // 4. Slot timeout footer (`[locktender] slot N timed out after ...`).
            if line.starts_with("[locktender] slot ") && line.contains("timed out") {
                failed_stage.get_or_insert_with(|| "slot-timeout".into());
                push_unique(&mut failed_tests, "stage:slot-timeout".into());
            }
        }

        if rust_failure_pending_summary
            || rust_declared_failed_total > rust_extracted_ids.len()
            || cargo_failed_targets.max(rust_test_failed_lines) > rust_failed_summaries
        {
            saw_unquarantinable_abort = true;
        }
        if saw_unquarantinable_abort {
            push_unique(&mut failed_tests, crate::STAGE_BUILD_OR_SUITE_ABORT.into());
        }

        if failed_tests.is_empty()
            && let Some(ref st) = failed_stage
        {
            push_unique(
                &mut failed_tests,
                format!(
                    "stage:{}",
                    shorten_stage_name_with_aliases(st, &self.stage_aliases)
                ),
            );
        }

        ExtractedLogAudit {
            failed_tests,
            quarantine_hits,
            failed_stage,
        }
    }
}

/// Extracted test failures only explain a failed stage marker when they were extracted inside that
/// very stage (opened by a matching `▶ ` marker). Unknown or different stage -> fail closed.
fn failures_belong_to_stage(
    extracted: usize,
    current_stage: &Option<String>,
    failed: &str,
) -> bool {
    extracted > 0
        && current_stage
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case(failed.trim()))
}

/// Strips only a trailing runner timing suffix (`Unit Tests (12.3s)`, `Build (1m 2s)`, `(850ms)`,
/// `(1:02)`), keeping parenthesized stage names such as `Rust Tests (workspace)` or
/// `Python Tests (3.12)` intact: a duration needs a unit (`h`/`m`/`s`) or a `:`.
fn strip_trailing_duration(name: &str) -> &str {
    let name = name.trim();
    let Some(body) = name.strip_suffix(')') else {
        return name;
    };
    let Some(idx) = body.rfind(" (") else {
        return name;
    };
    let inner = &body[idx + 2..];
    let is_duration = inner.as_bytes().first().is_some_and(u8::is_ascii_digit)
        && inner
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b':' | b' ' | b'h' | b'm' | b's'))
        && inner
            .bytes()
            .last()
            .is_some_and(|b| b.is_ascii_digit() || matches!(b, b'h' | b'm' | b's'))
        && (inner.contains(':') || inner.ends_with(['h', 'm', 's']));
    if is_duration {
        name[..idx].trim_end()
    } else {
        name
    }
}

/// Cargo's per-binary headers: `Running [unittests ]<src> (<binary path>)` and `Doc-tests <crate>`.
/// Test output such as `Running migrations...` must not be mistaken for a binary boundary.
fn is_cargo_binary_header(line: &str) -> bool {
    if let Some(krate) = line.strip_prefix("Doc-tests ") {
        return !krate.is_empty() && !krate.contains(char::is_whitespace);
    }
    let Some(rest) = line.strip_prefix("Running ") else {
        return false;
    };
    let rest = rest.strip_prefix("unittests ").unwrap_or(rest);
    let Some((src, binary)) = rest.split_once(' ') else {
        return false;
    };
    !src.is_empty()
        && binary
            .strip_prefix('(')
            .and_then(|b| b.strip_suffix(')'))
            .is_some_and(|b| b.contains(['/', '\\']))
}

/// `cargo test --no-fail-fast` summary: `error: 2 targets failed:` / `error: 1 target failed:`.
fn parse_cargo_failed_targets(line: &str) -> Option<usize> {
    let rest = line.strip_prefix("error: ")?;
    let (n, tail) = rest.split_once(' ')?;
    matches!(tail, "targets failed:" | "target failed:")
        .then(|| n.parse().ok())
        .flatten()
}

/// libtest's per-binary header (`running 3 tests` / `running 1 test`), printed even with `-q`.
fn is_libtest_running_header(line: &str) -> bool {
    line.strip_prefix("running ")
        .and_then(|r| r.strip_suffix(" tests").or_else(|| r.strip_suffix(" test")))
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn is_go_package_summary_line(raw_line: &str) -> bool {
    raw_line.starts_with("FAIL\t") || raw_line.starts_with("ok  \t") || raw_line.starts_with("?\t")
}

fn parse_rust_libtest_failed_count(line: &str) -> Option<usize> {
    let rest = line.strip_prefix("test result: FAILED.")?;
    for part in rest.split(';') {
        let trimmed = part.trim();
        if let Some(num_str) = trimmed.strip_suffix("failed") {
            return num_str.trim().parse::<usize>().ok();
        }
    }
    None
}

fn is_unquarantinable_build_or_suite_abort_line(raw_line: &str, trimmed: &str) -> bool {
    if raw_line.starts_with("FAIL\t")
        && (trimmed.contains("[build failed]") || trimmed.contains("[setup failed]"))
    {
        return true;
    }
    if trimmed.starts_with("FAIL ")
        && trimmed.ends_with(']')
        && trimmed.contains(" [ ")
        && !trimmed.contains(" > ")
    {
        // Vitest suite-level import/compile crash: `FAIL  src/broken.test.ts [ src/broken.test.ts ]`
        return true;
    }
    const ABORT_MARKERS: &[&str] = &[
        "Test suite failed to run",
        "Failed Suites ",
        "error: could not compile ",
        "error: aborting due to ",
        "error: linking with ",
        "ERROR collecting ",
        "ERROR at setup of ",
        "Interrupted: ",
        "BUILD FAILURE",
        "COMPILATION ERROR",
        "Build FAILED.",
        "SyntaxError: ",
        "Cannot find module ",
        "Segmentation fault",
        "AddressSanitizer:",
        "ThreadSanitizer:",
        "panic: test timed out",
        "fatal error: ",
        "has overflowed its stack",
        "SIGSEGV",
        "SIGABRT",
        "signal: killed",
        "signal: aborted",
        "signal: segmentation",
    ];
    if trimmed.starts_with("panic: ")
        || trimmed.starts_with("error[E")
        || trimmed.starts_with("error TS")
        || trimmed.contains(": error TS")
        || trimmed.contains(" - error TS")
    {
        return true;
    }
    ABORT_MARKERS.iter().any(|m| trimmed.contains(m))
}
