//! Cross-batch `main-flake` arithmetic: which failed batches are independent evidence.

use std::collections::BTreeSet;

use locktender_core::BatchId;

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
