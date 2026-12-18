//! Pure Monorepo Disjoint Path Queues (`[scopes.<name>]`) 3-rule router & config validator (`RFC 0007`).
//!
//! 1. All changed files match `fast_track_paths` -> `FastTrack` (`fast_cmd`).
//! 2. All changed files match exclusively one `[scopes.<name>]` (and zero `global_trigger_paths`) -> `Scoped(name)`.
//! 3. Cross-scope edits, unscoped shared files, or `global_trigger_paths` -> automatic `Global` barrier (`full_cmd`).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::glob::{path_matches_any, validate_glob_pattern};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProfileResourceReq {
    pub min_cores: u32,
    pub min_ram_gb: f64,
    /// Additional external daemon RAM per slot (e.g., `docker compose` Postgres/Redis/Kafka in `system.slice`).
    #[serde(default)]
    pub sidecar_ram_gb: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ScopeConfig {
    pub paths: Vec<String>,
    /// Optional scoped verification command (defaults to `[runner] full_cmd`).
    #[serde(default)]
    pub cmd: Option<String>,
    /// Optional scoped CPU core reservation (defaults to `[runner.resources.full] min_cores`).
    #[serde(default)]
    pub min_cores: Option<u32>,
    /// Optional scoped RAM reservation in GiB (defaults to `[runner.resources.full] min_ram_gb`).
    #[serde(default)]
    pub min_ram_gb: Option<f64>,
    /// Optional external Docker/DB sidecar RAM in GiB (defaults to `[runner.resources.full] sidecar_ram_gb`).
    #[serde(default)]
    pub sidecar_ram_gb: Option<f64>,
}

impl ScopeConfig {
    pub fn to_profile_req(&self, fallback_full: &ProfileResourceReq) -> ProfileResourceReq {
        ProfileResourceReq {
            min_cores: self.min_cores.unwrap_or(fallback_full.min_cores).max(1),
            min_ram_gb: self
                .min_ram_gb
                .unwrap_or(fallback_full.min_ram_gb)
                .max(0.5),
            sidecar_ram_gb: self
                .sidecar_ram_gb
                .unwrap_or(fallback_full.sidecar_ram_gb)
                .max(0.0),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScopeRoute {
    FastTrack { reason: String },
    Scoped { scope: String, reason: String },
    Global { reason: String },
}

impl ScopeRoute {
    pub fn queue_scope_opt(&self) -> Option<String> {
        match self {
            Self::Scoped { scope, .. } => Some(scope.clone()),
            Self::FastTrack { .. } | Self::Global { .. } => None,
        }
    }

    pub fn label(&self) -> &str {
        match self {
            Self::FastTrack { .. } => "fast_track",
            Self::Scoped { scope, .. } => scope.as_str(),
            Self::Global { .. } => "global",
        }
    }

    pub fn reason(&self) -> &str {
        match self {
            Self::FastTrack { reason }
            | Self::Scoped { reason, .. }
            | Self::Global { reason } => reason.as_str(),
        }
    }
}

/// Deterministically classifies a PR's changed file set into `FastTrack`, `Scoped(<name>)`, or `Global`.
pub fn classify_pr_scope(
    changed_files: &BTreeSet<String>,
    global_trigger_paths: &[String],
    fast_track_paths: &[String],
    scopes: &BTreeMap<String, ScopeConfig>,
) -> ScopeRoute {
    if changed_files.is_empty() {
        return ScopeRoute::Global {
            reason: "empty diff -> global barrier".into(),
        };
    }

    if !fast_track_paths.is_empty()
        && changed_files
            .iter()
            .all(|f| path_matches_any(f, fast_track_paths))
    {
        return ScopeRoute::FastTrack {
            reason: format!(
                "all {} file(s) matched `queue.fast_track_paths`",
                changed_files.len()
            ),
        };
    }

    if let Some(trig) = changed_files
        .iter()
        .find(|f| path_matches_any(f, global_trigger_paths))
    {
        return ScopeRoute::Global {
            reason: format!("file `{trig}` matched `queue.global_trigger_paths`"),
        };
    }

    if scopes.is_empty() {
        return ScopeRoute::Global {
            reason: "no `[scopes.*]` configured -> default global queue".into(),
        };
    }

    let mut matched_scopes_across_pr: BTreeSet<&str> = BTreeSet::new();
    for file in changed_files {
        if !fast_track_paths.is_empty() && path_matches_any(file, fast_track_paths) {
            continue;
        }
        let matching_for_file: Vec<&str> = scopes
            .iter()
            .filter(|(_, cfg)| path_matches_any(file, &cfg.paths))
            .map(|(name, _)| name.as_str())
            .collect();

        match matching_for_file.as_slice() {
            [] => {
                return ScopeRoute::Global {
                    reason: format!("unscoped shared path `{file}` matched no `[scopes.*]`"),
                };
            }
            [only_scope] => {
                matched_scopes_across_pr.insert(only_scope);
            }
            many => {
                return ScopeRoute::Global {
                    reason: format!(
                        "path `{file}` matched multiple overlapping scopes ({}) -> escalated to global",
                        many.join(", ")
                    ),
                };
            }
        }
    }

    match matched_scopes_across_pr.len() {
        0 => ScopeRoute::FastTrack {
            reason: "only fast-track paths touched".into(),
        },
        1 => {
            let winner = (*matched_scopes_across_pr.iter().next().unwrap()).to_owned();
            ScopeRoute::Scoped {
                reason: format!(
                    "all {} code file(s) matched `[scopes.{winner}]`",
                    changed_files.len()
                ),
                scope: winner,
            }
        }
        _ => {
            let joined = matched_scopes_across_pr
                .into_iter()
                .collect::<Vec<_>>()
                .join(", ");
            ScopeRoute::Global {
                reason: format!("cross-scope PR touched [{joined}] -> escalated to global"),
            }
        }
    }
}

/// Returns `true` when `[scopes.*]` is active and `changed_files` contains any non-fast-track
/// file outside a single disjoint scope (i.e. shared upstream code requiring cross-scope re-verification).
pub fn diff_touches_unscoped_shared_path(
    changed_files: &BTreeSet<String>,
    global_trigger_paths: &[String],
    fast_track_paths: &[String],
    scopes: &BTreeMap<String, ScopeConfig>,
) -> bool {
    if scopes.is_empty() {
        return false;
    }
    for file in changed_files {
        if !fast_track_paths.is_empty() && path_matches_any(file, fast_track_paths) {
            continue;
        }
        if path_matches_any(file, global_trigger_paths) {
            return true;
        }
        let hits = scopes
            .values()
            .filter(|cfg| path_matches_any(file, &cfg.paths))
            .count();
        if hits != 1 {
            return true;
        }
    }
    false
}

fn synthetic_probes_for_glob(pattern: &str) -> Vec<String> {
    let raw = pattern.trim();
    let dir_prefix = raw.ends_with('/');
    let trimmed = raw.trim_start_matches("./").trim_matches('/');
    if trimmed == "**" {
        return vec!["__probe__/sample.txt".into(), "__probe__.txt".into()];
    }
    if trimmed == "*" {
        return vec!["__probe__.txt".into(), "__probe__".into()];
    }
    if !dir_prefix
        && !trimmed.contains('/')
        && let Some(ext) = trimmed.strip_prefix("*.")
    {
        return vec![
            format!("__probe__.{ext}"),
            format!("__probe_dir__/__probe__.{ext}"),
        ];
    }

    let mut segs: Vec<&str> = trimmed.split('/').filter(|s| !s.is_empty()).collect();
    if dir_prefix && segs.last() != Some(&"**") {
        segs.push("**");
    }

    let materialize = |expand_double_star: bool| -> String {
        let mut out_segs = Vec::new();
        for (idx, seg) in segs.iter().enumerate() {
            if *seg == "**" {
                if idx + 1 == segs.len() {
                    out_segs.push("__probe__.txt".into());
                } else if expand_double_star {
                    out_segs.push("__probe_dir__".into());
                }
            } else {
                let mut concrete = String::new();
                let mut chars = seg.chars().peekable();
                while let Some(ch) = chars.next() {
                    match ch {
                        '\\' => {
                            if let Some(lit) = chars.next() {
                                concrete.push(lit);
                            }
                        }
                        '*' => concrete.push_str("__probe__"),
                        '?' => concrete.push('x'),
                        '[' => {
                            let negated = matches!(chars.peek(), Some('!' | '^'));
                            if negated {
                                chars.next();
                            }
                            let first = chars.next().unwrap_or('x');
                            for c in chars.by_ref() {
                                if c == ']' {
                                    break;
                                }
                            }
                            concrete.push(if negated { 'z' } else { first });
                        }
                        other => concrete.push(other),
                    }
                }
                out_segs.push(concrete);
            }
        }
        out_segs.join("/")
    };

    let mut probes = vec![materialize(true)];
    if segs.contains(&"**") {
        let collapsed = materialize(false);
        if !collapsed.is_empty() && !probes.contains(&collapsed) {
            probes.push(collapsed);
        }
    }
    probes
}

/// Validates `[scopes.<name>]` declarations for `locktender check-config`, returning `(hard_errors, overlap_warnings)`.
pub fn validate_scopes_config(
    scopes: &BTreeMap<String, ScopeConfig>,
) -> (Vec<String>, Vec<String>) {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    for (name, cfg) in scopes {
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("global")
            || trimmed.eq_ignore_ascii_case("fast_track")
        {
            errors.push(format!(
                "scope name `{name}` is reserved; choose a module name such as `web` or `go_api`"
            ));
        }
        if cfg.paths.is_empty() || cfg.paths.iter().all(|p| p.trim().is_empty()) {
            errors.push(format!("`[scopes.{name}]` has empty `paths = []`"));
        }
        for pat in &cfg.paths {
            if let Err(reason) = validate_glob_pattern(pat) {
                errors.push(format!("`[scopes.{name}]` invalid path glob: {reason}"));
            }
        }
    }

    let entries: Vec<(&String, &ScopeConfig)> = scopes.iter().collect();
    for i in 0..entries.len() {
        for j in (i + 1)..entries.len() {
            let (name_a, cfg_a) = entries[i];
            let (name_b, cfg_b) = entries[j];
            let mut found_overlap: Option<String> = None;

            for pat_a in &cfg_a.paths {
                for probe in synthetic_probes_for_glob(pat_a) {
                    if path_matches_any(&probe, &cfg_b.paths) {
                        found_overlap = Some(probe);
                        break;
                    }
                }
                if found_overlap.is_some() {
                    break;
                }
            }
            if found_overlap.is_none() {
                for pat_b in &cfg_b.paths {
                    for probe in synthetic_probes_for_glob(pat_b) {
                        if path_matches_any(&probe, &cfg_a.paths) {
                            found_overlap = Some(probe);
                            break;
                        }
                    }
                    if found_overlap.is_some() {
                        break;
                    }
                }
            }
            if let Some(sample) = found_overlap {
                warnings.push(format!(
                    "`[scopes.{name_a}]` and `[scopes.{name_b}]` have overlapping path patterns (e.g. `{sample}`); PRs matching both will escalate to `global`"
                ));
            }
        }
    }

    (errors, warnings)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn demo_scopes() -> BTreeMap<String, ScopeConfig> {
        let mut m = BTreeMap::new();
        m.insert(
            "web".into(),
            ScopeConfig {
                paths: vec!["apps/web/**".into(), "e2e/**".into()],
                cmd: Some("./scripts/ci-web.sh".into()),
                min_cores: Some(4),
                min_ram_gb: Some(3.0),
                sidecar_ram_gb: None,
            },
        );
        m.insert(
            "go_api".into(),
            ScopeConfig {
                paths: vec!["services/go-api/**".into()],
                cmd: Some("./scripts/ci-go.sh".into()),
                min_cores: Some(4),
                min_ram_gb: Some(2.0),
                sidecar_ram_gb: None,
            },
        );
        m
    }

    #[test]
    fn classifies_single_scope_cross_scope_shared_and_fast_track_cleanly() {
        let scopes = demo_scopes();
        let global_trig = vec!["Cargo.lock".into(), "migrations/**".into()];
        let fast_paths = vec!["docs/**".into(), "*.md".into()];

        let web_files = BTreeSet::from([
            "apps/web/src/App.tsx".to_string(),
            "e2e/login.spec.ts".to_string(),
            "docs/web-notes.md".to_string(),
        ]);
        assert!(matches!(
            classify_pr_scope(&web_files, &global_trig, &fast_paths, &scopes),
            ScopeRoute::Scoped { ref scope, .. } if scope == "web"
        ));
        assert!(!diff_touches_unscoped_shared_path(
            &web_files,
            &global_trig,
            &fast_paths,
            &scopes
        ));

        let cross = BTreeSet::from([
            "apps/web/src/api.ts".to_string(),
            "services/go-api/handler.go".to_string(),
        ]);
        assert!(matches!(
            classify_pr_scope(&cross, &global_trig, &fast_paths, &scopes),
            ScopeRoute::Global { .. }
        ));

        let shared = BTreeSet::from(["shared/proto.rs".to_string()]);
        assert!(matches!(
            classify_pr_scope(&shared, &global_trig, &fast_paths, &scopes),
            ScopeRoute::Global { .. }
        ));
        assert!(diff_touches_unscoped_shared_path(
            &shared,
            &global_trig,
            &fast_paths,
            &scopes
        ));

        let docs = BTreeSet::from(["docs/arch.md".to_string()]);
        assert!(matches!(
            classify_pr_scope(&docs, &global_trig, &fast_paths, &scopes),
            ScopeRoute::FastTrack { .. }
        ));
    }

    #[test]
    fn validator_catches_reserved_names_and_overlapping_scope_globs() {
        let mut bad = demo_scopes();
        bad.insert(
            "global".into(),
            ScopeConfig {
                paths: vec![],
                ..ScopeConfig::default()
            },
        );
        bad.insert(
            "all_services".into(),
            ScopeConfig {
                paths: vec!["services/**".into()],
                ..ScopeConfig::default()
            },
        );
        let (errs, warns) = validate_scopes_config(&bad);
        assert!(errs.iter().any(|e| e.contains("reserved")));
        assert!(errs.iter().any(|e| e.contains("empty `paths")));
        assert!(
            warns
                .iter()
                .any(|w| w.contains("go_api") && w.contains("all_services"))
        );

        // Bare `*` vs `*` / `*.md` and trailing-slash `docs/` vs `docs/api/**` must emit overlap warnings:
        let mut root_scopes = BTreeMap::new();
        root_scopes.insert(
            "root_a".into(),
            ScopeConfig {
                paths: vec!["*".into()],
                ..ScopeConfig::default()
            },
        );
        root_scopes.insert(
            "root_b".into(),
            ScopeConfig {
                paths: vec!["*".into()],
                ..ScopeConfig::default()
            },
        );
        root_scopes.insert(
            "docs_dir".into(),
            ScopeConfig {
                paths: vec!["docs/".into()],
                ..ScopeConfig::default()
            },
        );
        root_scopes.insert(
            "docs_api".into(),
            ScopeConfig {
                paths: vec!["docs/api/**".into()],
                ..ScopeConfig::default()
            },
        );
        let (root_errs, root_warns) = validate_scopes_config(&root_scopes);
        assert!(root_errs.is_empty(), "unexpected errors: {root_errs:?}");
        assert!(
            root_warns
                .iter()
                .any(|w| w.contains("root_a") && w.contains("root_b")),
            "bare `*` scopes must trigger overlap warning, got {root_warns:?}"
        );
        assert!(
            root_warns
                .iter()
                .any(|w| w.contains("docs_dir") && w.contains("docs_api")),
            "trailing-slash `docs/` must overlap `docs/api/**`, got {root_warns:?}"
        );
    }
}
