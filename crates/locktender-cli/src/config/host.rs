//! Host config: one daemon running a live set of project files (`include_configs`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use super::{AppConfig, WebhooksSection};

/// The file a daemon is started with.
#[derive(Debug, Clone)]
pub enum DaemonConfig {
    /// `[repo]` at the top: the file is the only project.
    Single { path: PathBuf },
    /// No `[repo]`: a host listing project files.
    Host { path: PathBuf, host: HostConfig },
}

/// Host config: the projects one daemon runs and the host-wide `[webhooks]` listener.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// Project config files, or directories whose `*.toml` files are projects (sorted by name).
    /// Relative paths resolve against the host config's directory.
    #[serde(default)]
    pub include_configs: Vec<PathBuf>,
    #[serde(default)]
    pub webhooks: WebhooksSection,
}

/// A project config file that could not be used.
#[derive(Debug, Clone)]
pub struct ProjectError {
    pub path: PathBuf,
    pub error: String,
}

impl std::fmt::Display for ProjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.error)
    }
}

/// Projects of a daemon config: usable ones plus per-file errors.
#[derive(Debug, Clone, Default)]
pub struct LoadedProjects {
    pub projects: Vec<AppConfig>,
    pub errors: Vec<ProjectError>,
}

impl DaemonConfig {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let table: toml::Table =
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))?;
        if table.contains_key("repo") {
            AppConfig::from_file(path)?;
            return Ok(Self::Single {
                path: path.to_path_buf(),
            });
        }
        let mut host: HostConfig = toml::from_str(&raw).with_context(|| {
            format!(
                "invalid host config {} (a file without `[repo]` may only set `include_configs` and `[webhooks]`)",
                path.display()
            )
        })?;
        let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
        for inc in &mut host.include_configs {
            if inc.is_relative() {
                *inc = base_dir.join(&*inc);
            }
        }
        Ok(Self::Host {
            path: path.to_path_buf(),
            host,
        })
    }

    pub fn path(&self) -> &Path {
        match self {
            Self::Single { path } | Self::Host { path, .. } => path,
        }
    }

    /// Host-wide webhook settings: the host's, or the single project's own.
    pub fn webhooks(&self) -> anyhow::Result<WebhooksSection> {
        Ok(match self {
            Self::Single { path } => AppConfig::from_file(path)?.webhooks,
            Self::Host { host, .. } => host.webhooks.clone(),
        })
    }

    /// Project files in load order; a missing `include_configs` entry is still listed so it is reported.
    pub fn project_files(&self) -> Vec<PathBuf> {
        match self {
            Self::Single { path } => vec![path.clone()],
            Self::Host { host, .. } => {
                let mut files = Vec::new();
                for inc in &host.include_configs {
                    if inc.is_dir() {
                        let mut in_dir: Vec<PathBuf> = std::fs::read_dir(inc)
                            .into_iter()
                            .flatten()
                            .flatten()
                            .map(|e| e.path())
                            .filter(|p| p.extension().is_some_and(|e| e == "toml") && p.is_file())
                            .collect();
                        in_dir.sort();
                        files.extend(in_dir);
                    } else {
                        files.push(inc.clone());
                    }
                }
                files
            }
        }
    }

    /// Paths whose modification marks the project set as stale: the root, included directories
    /// (files added or removed) and every project file.
    pub fn watched_paths(&self) -> Vec<PathBuf> {
        let mut paths = vec![self.path().to_path_buf()];
        if let Self::Host { host, .. } = self {
            paths.extend(host.include_configs.iter().filter(|p| p.is_dir()).cloned());
        }
        for file in self.project_files() {
            if !paths.contains(&file) {
                paths.push(file);
            }
        }
        paths
    }

    /// Loads every project file once; see [`ProjectSet`] for the daemon's long-lived view.
    pub fn load_projects(&self) -> LoadedProjects {
        ProjectSet::default().refresh(self)
    }
}

/// Live project set of a daemon. A bad edit never stops a running project: if its file turns
/// invalid or claims what another project holds, the project keeps its last valid config; the
/// error is reported until fixed.
#[derive(Debug, Default)]
pub struct ProjectSet {
    /// Result of the last refresh by project file, with pairwise disjoint claims.
    accepted: BTreeMap<PathBuf, AppConfig>,
}

struct Candidate {
    file: PathBuf,
    cfg: AppConfig,
    /// Set from the start for projects of the last refresh.
    accepted: bool,
    /// Config of the last refresh, if the file now claims another `root_dir` or other slots.
    previous: Option<AppConfig>,
}

impl ProjectSet {
    pub fn refresh(&mut self, root: &DaemonConfig) -> LoadedProjects {
        let mut errors = Vec::new();
        let mut candidates = Vec::new();
        for file in root.project_files() {
            let loaded = match root {
                DaemonConfig::Single { .. } => AppConfig::from_file(&file),
                DaemonConfig::Host { .. } => AppConfig::from_project_file(&file),
            };
            // `remove`: a file listed twice is the running project only once.
            let last = self.accepted.remove(&file);
            let accepted = last.is_some();
            let (cfg, previous) = match (loaded, last) {
                (Ok(cfg), last) => {
                    let previous = last.filter(|last| {
                        last.storage.root_dir != cfg.storage.root_dir
                            || last.claimed_slots() != cfg.claimed_slots()
                    });
                    (cfg, previous)
                }
                (Err(err), Some(last)) => {
                    errors.push(ProjectError {
                        path: file.clone(),
                        error: format!("{err:#} (keeping its last valid config)"),
                    });
                    (last, None)
                }
                (Err(err), None) => {
                    errors.push(ProjectError {
                        path: file,
                        error: format!("{err:#}"),
                    });
                    continue;
                }
            };
            candidates.push(Candidate {
                file,
                cfg,
                accepted,
                previous,
            });
        }

        while revert_colliding_edit(&mut candidates, &mut errors) {}
        // New projects take what is left, earlier files first.
        for i in 0..candidates.len() {
            if candidates[i].accepted {
                continue;
            }
            let clash = candidates
                .iter()
                .filter(|c| c.accepted)
                .find_map(|c| collision(&c.cfg, &candidates[i].cfg));
            match clash {
                Some(error) => errors.push(ProjectError {
                    path: candidates[i].file.clone(),
                    error,
                }),
                None => candidates[i].accepted = true,
            }
        }

        let mut projects = Vec::new();
        for c in candidates.into_iter().filter(|c| c.accepted) {
            projects.push(c.cfg.clone());
            self.accepted.insert(c.file, c.cfg);
        }
        LoadedProjects { projects, errors }
    }
}

/// Puts one running project whose edit collides with another running project back on its
/// previous config; `false` once there is none. A revert may expose the next collision, and
/// since the previous configs are disjoint, one side of every collision is an edit.
fn revert_colliding_edit(candidates: &mut [Candidate], errors: &mut Vec<ProjectError>) -> bool {
    for i in 0..candidates.len() {
        if !candidates[i].accepted || candidates[i].previous.is_none() {
            continue;
        }
        let clash = candidates.iter().enumerate().find_map(|(j, other)| {
            // Of two colliding edits the earlier file wins.
            let yields = other.previous.is_none() || j < i;
            (j != i && other.accepted && yields)
                .then(|| collision(&other.cfg, &candidates[i].cfg))
                .flatten()
        });
        if let Some(error) = clash
            && let Some(previous) = candidates[i].previous.take()
        {
            candidates[i].cfg = previous;
            errors.push(ProjectError {
                path: candidates[i].file.clone(),
                error: format!("{error} (keeping its last valid config)"),
            });
            return true;
        }
    }
    false
}

/// Why `cfg` cannot run next to `holder`.
fn collision(holder: &AppConfig, cfg: &AppConfig) -> Option<String> {
    if holder.storage.root_dir == cfg.storage.root_dir {
        return Some(format!(
            "`root_dir = {}` is already used by `{}`",
            cfg.storage.root_dir.display(),
            holder.slug()
        ));
    }
    let held = holder.claimed_slots();
    let slot = cfg.claimed_slots().into_iter().find(|s| held.contains(s))?;
    Some(format!(
        "`LOCKTENDER_SLOT_ID = {slot}` is already claimed by `{}` (including elastic `max_batch_slots`; give projects disjoint ranges such as `[0, 1]` and `[10, 11]`)",
        holder.slug()
    ))
}

/// Resolves the project a CLI command acts on: the single project of a `[repo]` config, or the
/// `--repo` (`owner/name` or a unique `name`) of a host config, which may be omitted when the
/// host runs exactly one project.
pub fn load_project(config: &Path, repo: Option<&str>) -> anyhow::Result<AppConfig> {
    let root = DaemonConfig::load(config)?;
    if let DaemonConfig::Single { path } = &root {
        let cfg = AppConfig::from_file(path)?;
        if let Some(want) = repo
            && !repo_matches(&cfg, want)
        {
            bail!(
                "{} configures `{}`, not `{want}`",
                path.display(),
                cfg.slug()
            );
        }
        return Ok(cfg);
    }
    let LoadedProjects { projects, errors } = root.load_projects();
    let mut matching: Vec<AppConfig> = match repo {
        Some(want) => projects
            .iter()
            .filter(|c| repo_matches(c, want))
            .cloned()
            .collect(),
        None if projects.len() == 1 => projects.clone(),
        None => Vec::new(),
    };
    if matching.len() == 1 {
        return Ok(matching.remove(0));
    }
    let known: Vec<String> = projects.iter().map(AppConfig::slug).collect();
    let mut msg = match repo {
        Some(want) if matching.is_empty() => format!("no project `{want}` in {}", config.display()),
        Some(want) => format!(
            "`{want}` is ambiguous in {}: use `owner/name`",
            config.display()
        ),
        None => format!(
            "{} runs {} projects: pass `--repo <owner/name>`",
            config.display(),
            projects.len()
        ),
    };
    msg.push_str(&format!("; projects: {known:?}"));
    for err in errors {
        msg.push_str(&format!("\n  [error] {err}"));
    }
    bail!(msg)
}

fn repo_matches(cfg: &AppConfig, want: &str) -> bool {
    cfg.slug().eq_ignore_ascii_case(want) || cfg.repo.name.eq_ignore_ascii_case(want)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{host_with_projects_dir, project_toml};
    use tempfile::TempDir;

    #[test]
    fn broken_or_colliding_project_files_are_isolated() {
        let tmp = TempDir::new().unwrap();
        let (host, dir) = host_with_projects_dir(tmp.path());
        let origin = tmp.path().join("o.git");
        let alpha = dir.join("a-alpha.toml");
        std::fs::write(
            &alpha,
            project_toml("repo-alpha", &origin, &tmp.path().join("ra"), 0, "true"),
        )
        .unwrap();
        let root = DaemonConfig::load(&host).unwrap();
        let mut set = ProjectSet::default();
        assert_eq!(set.refresh(&root).projects.len(), 1);

        // alpha turns invalid (keeps its last valid config); beta claims alpha's slot;
        // gamma sets a host-only section; delta is fine.
        std::fs::write(&alpha, "[repo\n").unwrap();
        std::fs::write(
            dir.join("b-beta.toml"),
            project_toml("repo-beta", &origin, &tmp.path().join("rb"), 1, "true"),
        )
        .unwrap();
        let mut gamma = project_toml("repo-gamma", &origin, &tmp.path().join("rc"), 20, "true");
        gamma.push_str("\n[webhooks]\nenabled = true\n");
        std::fs::write(dir.join("c-gamma.toml"), gamma).unwrap();
        std::fs::write(
            dir.join("d-delta.toml"),
            project_toml("repo-delta", &origin, &tmp.path().join("rd"), 30, "true"),
        )
        .unwrap();

        let loaded = set.refresh(&root);
        let slugs: Vec<String> = loaded.projects.iter().map(AppConfig::slug).collect();
        assert_eq!(slugs, ["corp/repo-alpha", "corp/repo-delta"]);
        let errors: Vec<String> = loaded.errors.iter().map(ToString::to_string).collect();
        assert_eq!(errors.len(), 3, "{errors:#?}");
        assert!(
            errors[0].contains("a-alpha.toml")
                && errors[0].contains("keeping its last valid config")
        );
        assert!(errors[1].contains("c-gamma.toml") && errors[1].contains("`webhooks`"));
        assert!(errors[2].contains("b-beta.toml") && errors[2].contains("LOCKTENDER_SLOT_ID = 1"));
    }

    /// Writes project files (name, slot; also claims slot + 1) and refreshes the set.
    fn refresh_with(
        set: &mut ProjectSet,
        tmp: &Path,
        files: &[(&str, u32)],
    ) -> (Vec<(String, u32)>, Vec<String>) {
        let (host, dir) = host_with_projects_dir(tmp);
        for (name, slot) in files {
            let toml = project_toml(name, &tmp.join("o.git"), &tmp.join(name), *slot, "true");
            std::fs::write(dir.join(format!("{name}.toml")), toml).unwrap();
        }
        let loaded = set.refresh(&DaemonConfig::load(&host).unwrap());
        let projects = loaded
            .projects
            .iter()
            .map(|c| (c.repo.name.clone(), c.runner.batch_slots[0]))
            .collect();
        let errors = loaded.errors.iter().map(ToString::to_string).collect();
        (projects, errors)
    }

    fn set_of(projects: &[(&str, u32)]) -> Vec<(String, u32)> {
        projects.iter().map(|(n, s)| ((*n).into(), *s)).collect()
    }

    #[test]
    fn colliding_newcomer_that_sorts_first_waits_for_the_running_project() {
        let tmp = TempDir::new().unwrap();
        let mut set = ProjectSet::default();
        refresh_with(&mut set, tmp.path(), &[("specforge", 0)]);

        // Refreshing again must not promote the rejected file.
        for _ in 0..2 {
            let (projects, errors) = refresh_with(&mut set, tmp.path(), &[("orchestra", 1)]);
            assert_eq!(projects, set_of(&[("specforge", 0)]));
            assert_eq!(errors.len(), 1, "{errors:#?}");
            assert!(errors[0].contains("orchestra.toml") && errors[0].contains("corp/specforge"));
        }

        std::fs::remove_file(tmp.path().join("projects/specforge.toml")).unwrap();
        let (projects, errors) = refresh_with(&mut set, tmp.path(), &[]);
        assert_eq!(projects, set_of(&[("orchestra", 1)]));
        assert!(errors.is_empty(), "{errors:#?}");
    }

    #[test]
    fn colliding_edits_of_running_projects_are_reverted() {
        let tmp = TempDir::new().unwrap();
        let mut set = ProjectSet::default();
        let running = [("a", 0), ("b", 10), ("c", 20)];
        refresh_with(&mut set, tmp.path(), &running);

        // `a` edits itself onto `b`, which sorts later and did not change.
        let (projects, errors) = refresh_with(&mut set, tmp.path(), &[("a", 10)]);
        assert_eq!(projects, set_of(&running));
        assert_eq!(errors.len(), 1, "{errors:#?}");
        assert!(errors[0].contains("a.toml") && errors[0].contains("keeping its last valid"));

        // `b` moves onto `c` and has to stay, so `a` cannot have the slots of `b` either.
        let (projects, errors) = refresh_with(&mut set, tmp.path(), &[("b", 20)]);
        assert_eq!(projects, set_of(&running));
        assert_eq!(errors.len(), 2, "{errors:#?}");

        // Edits that fit together apply together: a rotation.
        let rotated = [("a", 10), ("b", 20), ("c", 0)];
        let (projects, errors) = refresh_with(&mut set, tmp.path(), &rotated);
        assert_eq!(projects, set_of(&rotated));
        assert!(errors.is_empty(), "{errors:#?}");

        // Two edits onto the same free slots: the earlier file gets them.
        let (projects, errors) = refresh_with(&mut set, tmp.path(), &[("a", 30), ("b", 30)]);
        assert_eq!(projects, set_of(&[("a", 30), ("b", 20), ("c", 0)]));
        assert_eq!(errors.len(), 1, "{errors:#?}");
    }

    #[test]
    fn project_file_listed_twice_runs_once() {
        let tmp = TempDir::new().unwrap();
        let mut set = ProjectSet::default();
        refresh_with(&mut set, tmp.path(), &[("a", 0)]);
        let host = tmp.path().join("host.toml");
        std::fs::write(
            &host,
            "include_configs = [\"projects\", \"projects/a.toml\"]\n",
        )
        .unwrap();
        let loaded = set.refresh(&DaemonConfig::load(&host).unwrap());
        assert_eq!((loaded.projects.len(), loaded.errors.len()), (1, 1));
    }

    #[test]
    fn cli_selects_a_project_of_a_host_config() {
        let tmp = TempDir::new().unwrap();
        let (host, dir) = host_with_projects_dir(tmp.path());
        let origin = tmp.path().join("o.git");
        let one = dir.join("alpha.toml");
        std::fs::write(
            &one,
            project_toml("repo-alpha", &origin, &tmp.path().join("ra"), 0, "true"),
        )
        .unwrap();
        assert_eq!(load_project(&host, None).unwrap().slug(), "corp/repo-alpha");
        std::fs::write(
            dir.join("beta.toml"),
            project_toml("repo-beta", &origin, &tmp.path().join("rb"), 10, "true"),
        )
        .unwrap();

        let err = load_project(&host, None).unwrap_err().to_string();
        assert!(
            err.contains("--repo") && err.contains("corp/repo-beta"),
            "{err}"
        );
        assert_eq!(
            load_project(&host, Some("repo-beta")).unwrap().slug(),
            "corp/repo-beta"
        );
        assert_eq!(
            load_project(&host, Some("CORP/repo-alpha")).unwrap().slug(),
            "corp/repo-alpha"
        );
        assert!(load_project(&host, Some("nope")).is_err());
        // A single-project file is its own project; a different --repo is a mistake.
        assert_eq!(load_project(&one, None).unwrap().slug(), "corp/repo-alpha");
        assert!(load_project(&one, Some("repo-beta")).is_err());
    }

    #[test]
    fn single_project_config_rejects_multi_project_keys() {
        let tmp = TempDir::new().unwrap();
        let base = project_toml(
            "repo-alpha",
            &tmp.path().join("o.git"),
            &tmp.path().join("ra"),
            0,
            "true",
        );
        for (extra, needle) in [
            ("include_configs = [\"x.toml\"]\n", "`include_configs`"),
            ("[[repos]]\nname = \"x\"\n", "`[[repos]]`"),
        ] {
            let path = tmp.path().join("p.toml");
            std::fs::write(&path, format!("{extra}{base}")).unwrap();
            let err = format!("{:#}", DaemonConfig::load(&path).unwrap_err());
            assert!(err.contains(needle), "{err}");
        }
        let host = tmp.path().join("h.toml");
        std::fs::write(&host, "[queue]\nmax_batch_size = 2\n").unwrap();
        assert!(
            DaemonConfig::load(&host).is_err(),
            "a host config sets no project sections"
        );
        std::fs::write(&host, "").unwrap();
        assert!(
            DaemonConfig::load(&host)
                .unwrap()
                .load_projects()
                .projects
                .is_empty()
        );
    }
}
