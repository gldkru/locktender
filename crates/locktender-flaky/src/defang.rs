//! Pure Run-But-Defang quarantine evaluator & Strict Fix Rule (`RFC 0005` & `RFC 0008` Section 5.2).

use std::collections::BTreeSet;

use crate::{is_quarantinable_test_id, push_unique};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefangVerdict {
    Pass,
    Defanged {
        hits: Vec<String>,
    },
    Fail {
        exit_code: i32,
        blocking_failures: Vec<String>,
    },
}

fn is_generic_stem(stem: &str) -> bool {
    matches!(
        stem,
        "mod"
            | "lib"
            | "main"
            | "index"
            | "init"
            | "test"
            | "tests"
            | "spec"
            | "specs"
            | "helper"
            | "helpers"
            | "support"
            | "common"
            | "server"
            | "client"
            | "crates"
            | "suite"
    )
}

/// Checks whether a set of changed file paths touches files or module directories associated with `test_id`.
///
/// Used both by the **Strict Fix Rule** (refusing quarantine exemption if a PR modified the failing test)
/// and by **Main-Flake Detection** (verifying failing batches are disjoint from the failing test's paths,
/// and lifting temporary main-flake quarantine once a fix touching those paths lands).
pub fn pr_touches_failing_test(test_id: &str, changed_files: &BTreeSet<String>) -> bool {
    let tid_lower = test_id.to_ascii_lowercase();
    let module_segments: Vec<&str> = tid_lower
        .split([':', '/', '.', ' ', '>', '›', '\\'])
        .map(str::trim)
        .filter(|seg| seg.len() >= 5 && !is_generic_stem(seg))
        .collect();

    for raw_file in changed_files {
        let file = raw_file.trim().trim_start_matches("./");
        if file.is_empty() {
            continue;
        }
        let file_lower = file.to_ascii_lowercase();
        if tid_lower.contains(&file_lower) || file_lower.contains(&tid_lower) {
            return true;
        }
        let basename = file.rsplit('/').next().unwrap_or(file);
        let stem = basename
            .rsplit_once('.')
            .map_or(basename, |(s, _)| s)
            .to_ascii_lowercase();
        if stem.len() >= 4 && !is_generic_stem(&stem) && tid_lower.contains(&stem) {
            return true;
        }
        for path_comp in file_lower.split('/') {
            let comp_stem = path_comp
                .rsplit_once('.')
                .map_or(path_comp, |(s, _)| s);
            if comp_stem.len() >= 5
                && !is_generic_stem(comp_stem)
                && module_segments.contains(&comp_stem)
            {
                return true;
            }
        }
    }
    false
}

fn normalize_test_id(raw: &str) -> &str {
    raw.trim().trim_start_matches("./")
}

fn matches_quarantine_entry(test_id: &str, quarantined: &[String]) -> bool {
    let norm_tid = normalize_test_id(test_id);
    if norm_tid.is_empty() {
        return false;
    }
    quarantined.iter().any(|q| {
        let qt = normalize_test_id(q);
        if qt.is_empty() || !is_quarantinable_test_id(qt) {
            return false;
        }
        if let Some(prefix) = qt.strip_suffix('*') {
            prefix.len() >= 4 && norm_tid.starts_with(prefix)
        } else {
            norm_tid == qt
        }
    })
}

/// Evaluates whether a non-zero test exit code is strictly and completely explained by untouched
/// quarantined flakes.
///
/// Fails closed whenever:
/// - zero test IDs were extracted,
/// - any unquarantinable build/suite/stage abort (`stage:...`) was observed alongside test failures,
/// - any failing test ID is not matched (exact match or explicit trailing `*`) in `quarantined_patterns`, or
/// - `changed_files` touches the failing test's file/module (**Strict Fix Rule**).
pub fn evaluate_defang_check(
    exit_code: i32,
    failed_tests: &[String],
    quarantined_patterns: &[String],
    changed_files: &BTreeSet<String>,
) -> DefangVerdict {
    if exit_code == 0 {
        return DefangVerdict::Pass;
    }

    let unquarantinable: Vec<String> = failed_tests
        .iter()
        .filter(|id| !is_quarantinable_test_id(id))
        .cloned()
        .collect();
    if !unquarantinable.is_empty() {
        return DefangVerdict::Fail {
            exit_code,
            blocking_failures: unquarantinable,
        };
    }

    let real_failures: Vec<&String> = failed_tests
        .iter()
        .filter(|id| is_quarantinable_test_id(id))
        .collect();
    if real_failures.is_empty() {
        return DefangVerdict::Fail {
            exit_code,
            blocking_failures: vec!["stage:unexplained_nonzero_exit".into()],
        };
    }

    let mut defanged_hits = Vec::new();
    let mut blocking = Vec::new();

    for fail_id in real_failures {
        if matches_quarantine_entry(fail_id, quarantined_patterns)
            && !pr_touches_failing_test(fail_id, changed_files)
        {
            push_unique(&mut defanged_hits, fail_id.clone());
        } else {
            push_unique(&mut blocking, fail_id.clone());
        }
    }

    if blocking.is_empty() && !defanged_hits.is_empty() {
        DefangVerdict::Defanged {
            hits: defanged_hits,
        }
    } else {
        DefangVerdict::Fail {
            exit_code,
            blocking_failures: blocking,
        }
    }
}
