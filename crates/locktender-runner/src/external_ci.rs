//! Pluggable External CI Orchestrator Backend (`backend = "external_ci"`, `RFC 0008` Section 3).
//!
//! Connects Locktender to Jenkins, TeamCity, Buildkite, GitLab CI Pipelines, or custom enterprise
//! build farms via three simple subprocess hooks (`start_cmd`, `poll_cmd`, `cancel_cmd`) plus
//! optional automatic Git staging-ref pushes (`refs/heads/locktender-ci/slot-{slot}`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::GitEngine;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};

const EXIT_CODE_STILL_RUNNING: i32 = 10;
const EXIT_CODE_TEMPFAIL_RUNNING: i32 = 75;

#[derive(Debug, Clone)]
pub struct ExternalCiConfig {
    pub push_staging_ref: Option<String>,
    pub cleanup_staging_ref: bool,
    pub poll_interval_secs: u64,
    pub hook_timeout_secs: u64,
    pub start_cmd: String,
    pub poll_cmd: String,
    pub cancel_cmd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub logs_dir: PathBuf,
    pub run_timeout: Duration,
}

struct ActiveExternalRun {
    spec: SlotRunSpec,
    external_run_id: String,
    staging_ref: Option<String>,
    started_at: Instant,
    next_poll_at: Instant,
    log_path: PathBuf,
    junit_path: PathBuf,
}

#[derive(Clone)]
pub struct ExternalCiBackend {
    git: GitEngine,
    cfg: Arc<ExternalCiConfig>,
    runs: Arc<Mutex<BTreeMap<SlotId, ActiveExternalRun>>>,
}

impl ExternalCiBackend {
    pub fn new(git: GitEngine, cfg: ExternalCiConfig) -> Self {
        Self {
            git,
            cfg: Arc::new(cfg),
            runs: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn expand_staging_ref(&self, slot: SlotId, batch_id: BatchId) -> Option<String> {
        self.cfg
            .push_staging_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|tpl| {
                tpl.replace("{slot}", &slot.to_string())
                    .replace("{batch}", &batch_id.to_string())
            })
    }

    async fn push_or_delete_staging_ref(
        &self,
        commit_opt: Option<&str>,
        staging_ref: &str,
    ) -> Result<(), AdapterError> {
        let bare = self.git.bare_dir().to_path_buf();
        let is_push = commit_opt.is_some();
        let refspec = match commit_opt {
            Some(sha) => format!("+{sha}:{staging_ref}"),
            None => format!(":{staging_ref}"),
        };
        let limits = self.git.network_limits().clone();
        tokio::task::spawn_blocking(move || {
            let mut cmd = locktender_git::network_git();
            cmd.arg("--git-dir")
                .arg(&bare)
                .args(["push", "--quiet", "origin", &refspec]);
            let out = locktender_git::run_network_git(cmd, "git push staging ref", &limits)
                .map_err(|e| AdapterError::Runner(e.to_string()))?;
            if !out.status.success() && is_push {
                return Err(AdapterError::Runner(format!(
                    "git push `{refspec}` failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            Ok(())
        })
        .await
        .map_err(|e| AdapterError::Runner(format!("staging ref join error: {e}")))?
    }

    async fn invoke_hook(
        &self,
        cmd_str: &str,
        spec: &SlotRunSpec,
        run_id: Option<&str>,
        staging_ref: Option<&str>,
        junit_path: &std::path::Path,
        stdin_bytes: Option<&[u8]>,
    ) -> Result<(Option<i32>, String, String), AdapterError> {
        let profile_label = match spec.profile {
            RunProfile::Full => "full",
            RunProfile::Fast => "fast",
        };
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c")
            .arg(cmd_str)
            .envs(&self.cfg.env)
            .env("LOCKTENDER_SLOT_ID", spec.slot.to_string())
            .env("LOCKTENDER_BATCH_ID", spec.batch_id.to_string())
            .env("LOCKTENDER_PROFILE", profile_label)
            .env(
                "LOCKTENDER_SCOPE",
                spec.scope.as_deref().unwrap_or("global"),
            )
            .env("LOCKTENDER_BASE_SHA", spec.base_sha.as_str())
            .env("LOCKTENDER_COMMIT_SHA", spec.commit_sha.as_str())
            .env("LOCKTENDER_ATTEMPT", spec.attempt.to_string())
            .env("LOCKTENDER_JUNIT_PATH", junit_path)
            .env(
                "LOCKTENDER_QUARANTINED_TESTS",
                spec.quarantined_tests.join("\n"),
            )
            // External CI must pick a separate cache namespace for untrusted (fork) trees itself.
            .env("LOCKTENDER_TRUSTED", if spec.trusted { "1" } else { "0" })
            .stdin(if stdin_bytes.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(rid) = run_id {
            cmd.env("LOCKTENDER_EXTERNAL_RUN_ID", rid);
        }
        if let Some(sref) = staging_ref {
            cmd.env("LOCKTENDER_STAGING_REF", sref);
        }
        #[cfg(unix)]
        cmd.process_group(0);
        cmd.kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            AdapterError::Runner(format!("external_ci hook `{cmd_str}` spawn failed: {e}"))
        })?;
        let pgid = child.id();
        if let (Some(bytes), Some(mut stdin)) = (stdin_bytes, child.stdin.take()) {
            let _ = stdin.write_all(bytes).await;
            let _ = stdin.shutdown().await;
        }
        let timeout = Duration::from_secs(self.cfg.hook_timeout_secs.max(2));
        let out = match tokio::time::timeout(timeout, child.wait_with_output()).await {
            Ok(res) => res,
            Err(_) => {
                #[cfg(unix)]
                if let Some(pid) = pgid {
                    unsafe {
                        let _ = libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                }
                return Err(AdapterError::Runner(format!(
                    "external_ci hook `{cmd_str}` timed out after {timeout:?}"
                )));
            }
        }
        .map_err(|e| {
            AdapterError::Runner(format!("external_ci hook `{cmd_str}` wait error: {e}"))
        })?;

        Ok((
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ))
    }
}

impl CiBackend for ExternalCiBackend {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;
        std::fs::create_dir_all(&self.cfg.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;

        let staging_ref = self.expand_staging_ref(spec.slot, spec.batch_id);
        if let Some(ref sref) = staging_ref {
            self.push_or_delete_staging_ref(Some(spec.commit_sha.as_str()), sref)
                .await?;
        }

        let junit_path = self.cfg.logs_dir.join(format!(
            "batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        ));
        let _ = std::fs::remove_file(&junit_path);
        let log_path = self.cfg.logs_dir.join(format!(
            "batch-{}-slot-{}-try-{}.log",
            spec.batch_id, spec.slot, spec.attempt
        ));

        let spec_json = serde_json::to_vec(&spec).unwrap_or_default();
        let (code, stdout, stderr) = self
            .invoke_hook(
                &self.cfg.start_cmd,
                &spec,
                None,
                staging_ref.as_deref(),
                &junit_path,
                Some(&spec_json),
            )
            .await?;
        if code != Some(0) {
            return Err(AdapterError::Runner(format!(
                "external_ci `start_cmd` failed (code {code:?}): {} {}",
                stderr.trim(),
                stdout.trim()
            )));
        }

        let external_run_id = stdout
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("external-run")
            .to_owned();

        let now_inst = Instant::now();
        let mut guard = self.runs.lock().expect("external_ci mutex");
        guard.insert(
            spec.slot,
            ActiveExternalRun {
                spec,
                external_run_id,
                staging_ref,
                started_at: now_inst,
                next_poll_at: now_inst,
                log_path,
                junit_path,
            },
        );
        Ok(())
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        let snapshot = {
            let guard = self.runs.lock().expect("external_ci mutex");
            let Some(run) = guard.get(&slot) else {
                return Ok(SlotPollOutcome::Idle);
            };
            let batch_id = run.spec.batch_id;
            let timed_out = run.started_at.elapsed() >= self.cfg.run_timeout;
            if !timed_out && Instant::now() < run.next_poll_at {
                return Ok(SlotPollOutcome::Running { batch_id });
            }
            (
                run.spec.clone(),
                run.external_run_id.clone(),
                run.staging_ref.clone(),
                run.started_at.elapsed(),
                timed_out,
                run.log_path.clone(),
                run.junit_path.clone(),
            )
        };

        let (spec, run_id, staging_ref, elapsed, timed_out, log_path, junit_path) = snapshot;
        if timed_out {
            let _ = self.cancel_slot(slot).await;
            let tail = format!(
                "[locktender] external_ci run `{run_id}` on slot {slot} timed out after {:?}",
                self.cfg.run_timeout
            );
            let _ = std::fs::write(&log_path, &tail);
            return Ok(SlotPollOutcome::Finished {
                batch_id: spec.batch_id,
                passed: false,
                log_tail: tail,
                metrics: Some(SlotRunMetrics {
                    warmth: SlotWarmth::Warm,
                    duration_secs: elapsed.as_secs(),
                    peak_pgid_rss_mb: 0,
                    baseline_host_used_ram_mb: 0,
                    peak_host_used_ram_mb: 0,
                    peak_load1: 0.0,
                    peak_cpu_psi_pct: 0.0,
                    allocated_cores: spec.allocated_cores.unwrap_or(1),
                    log_path: Some(log_path.to_string_lossy().into_owned()),
                    junit_path: None,
                    exit_code: None,
                }),
            });
        }

        let (code, stdout, stderr) = self
            .invoke_hook(
                &self.cfg.poll_cmd,
                &spec,
                Some(&run_id),
                staging_ref.as_deref(),
                &junit_path,
                None,
            )
            .await?;

        if matches!(
            code,
            Some(EXIT_CODE_STILL_RUNNING | EXIT_CODE_TEMPFAIL_RUNNING)
        ) {
            let mut guard = self.runs.lock().expect("external_ci mutex");
            if let Some(active) = guard.get_mut(&slot)
                && active.spec.batch_id == spec.batch_id
            {
                active.next_poll_at =
                    Instant::now() + Duration::from_secs(self.cfg.poll_interval_secs);
            }
            return Ok(SlotPollOutcome::Running {
                batch_id: spec.batch_id,
            });
        }

        {
            let mut guard = self.runs.lock().expect("external_ci mutex");
            guard.remove(&slot);
        }
        if self.cfg.cleanup_staging_ref
            && let Some(ref sref) = staging_ref
        {
            let _ = self.push_or_delete_staging_ref(None, sref).await;
        }

        let combined = if stderr.trim().is_empty() {
            stdout
        } else {
            format!("{stdout}\n{stderr}")
        };
        let _ = std::fs::write(&log_path, &combined);
        let lines: Vec<&str> = combined.lines().collect();
        let tail = lines[lines.len().saturating_sub(80)..].join("\n");
        let passed = code == Some(0);

        Ok(SlotPollOutcome::Finished {
            batch_id: spec.batch_id,
            passed,
            log_tail: tail,
            metrics: Some(SlotRunMetrics {
                warmth: SlotWarmth::Warm,
                duration_secs: elapsed.as_secs(),
                peak_pgid_rss_mb: 0,
                baseline_host_used_ram_mb: 0,
                peak_host_used_ram_mb: 0,
                peak_load1: 0.0,
                peak_cpu_psi_pct: 0.0,
                allocated_cores: spec.allocated_cores.unwrap_or(1),
                log_path: Some(log_path.to_string_lossy().into_owned()),
                junit_path: junit_path
                    .exists()
                    .then(|| junit_path.to_string_lossy().into_owned()),
                exit_code: code,
            }),
        })
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        let removed = {
            let mut guard = self.runs.lock().expect("external_ci mutex");
            guard.remove(&slot)
        };
        if let Some(run) = removed {
            if let Some(ref cancel_cmd) = self.cfg.cancel_cmd
                && !cancel_cmd.trim().is_empty()
            {
                let _ = self
                    .invoke_hook(
                        cancel_cmd,
                        &run.spec,
                        Some(&run.external_run_id),
                        run.staging_ref.as_deref(),
                        &run.junit_path,
                        None,
                    )
                    .await;
            }
            if self.cfg.cleanup_staging_ref
                && let Some(ref sref) = run.staging_ref
            {
                let _ = self.push_or_delete_staging_ref(None, sref).await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::CommitSha;
    use tempfile::TempDir;

    #[tokio::test]
    async fn external_ci_pushes_staging_ref_polls_mock_jenkins_and_cancels_cleanly() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        let run_git = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@localhost")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@localhost")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("Jenkinsfile"), "pipeline {}\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "init"]);
        let sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        let state_dir = tmp.path().join("mock-jenkins");
        std::fs::create_dir_all(&state_dir).unwrap();
        let cancelled_marker = state_dir.join("cancelled.txt");

        let backend = ExternalCiBackend::new(
            git,
            ExternalCiConfig {
                push_staging_ref: Some("refs/heads/locktender-ci/slot-{slot}".into()),
                cleanup_staging_ref: true,
                poll_interval_secs: 0,
                hook_timeout_secs: 10,
                start_cmd: "echo jenkins-job-${LOCKTENDER_BATCH_ID}-slot-${LOCKTENDER_SLOT_ID}"
                    .into(),
                poll_cmd: format!(
                    "FLAG=\"{}/${{LOCKTENDER_EXTERNAL_RUN_ID}}\"; \
                     if [ ! -f \"$FLAG\" ]; then touch \"$FLAG\"; exit 10; fi; \
                     printf '<testsuite><testcase classname=\"rb\" name=\"user_spec\"/></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\"; \
                     echo \"JENKINS_SUCCESS ${{LOCKTENDER_EXTERNAL_RUN_ID}}\"; exit 0",
                    state_dir.display()
                ),
                cancel_cmd: Some(format!(
                    "echo \"$LOCKTENDER_EXTERNAL_RUN_ID\" > \"{}\"",
                    cancelled_marker.display()
                )),
                env: BTreeMap::new(),
                logs_dir: tmp.path().join("logs"),
                run_timeout: Duration::from_secs(30),
            },
        );

        let spec = SlotRunSpec {
            slot: 0,
            batch_id: 77,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: Some("ruby_app".into()),
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Warm,
            allocated_cores: Some(4),
            allocated_ram_mb: Some(4096),
            quarantined_tests: vec![],
            trusted: true,
        };

        backend.start_slot(spec.clone()).await.unwrap();
        // Verify staging ref `refs/heads/locktender-ci/slot-0` was pushed to `origin.git` for Jenkins!
        let origin_ref = run_git(&origin, &["rev-parse", "refs/heads/locktender-ci/slot-0"]);
        assert_eq!(origin_ref, sha.as_str());

        // Poll 1 -> exit 10 -> Running!
        assert_eq!(
            backend.poll_slot(0).await.unwrap(),
            SlotPollOutcome::Running { batch_id: 77 }
        );

        // Poll 2 -> exit 0 -> Finished + JUnit XML written + staging ref cleaned up!
        match backend.poll_slot(0).await.unwrap() {
            SlotPollOutcome::Finished {
                batch_id,
                passed,
                log_tail,
                metrics,
            } => {
                assert_eq!(batch_id, 77);
                assert!(passed);
                assert!(log_tail.contains("JENKINS_SUCCESS jenkins-job-77-slot-0"));
                assert!(metrics.unwrap().junit_path.is_some());
            }
            other => panic!("expected Finished, got {other:?}"),
        }

        // Test cancellation on slot 1:
        let mut spec2 = spec;
        spec2.slot = 1;
        spec2.batch_id = 78;
        backend.start_slot(spec2).await.unwrap();
        backend.cancel_slot(1).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&cancelled_marker).unwrap().trim(),
            "jenkins-job-78-slot-1"
        );
    }
}
