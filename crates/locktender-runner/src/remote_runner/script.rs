//! Shell scripts the coordinator generates for a remote slot worker.

use locktender_core::RunProfile;
use locktender_git::CacheNamespace;

use super::RemoteSlotNodeConfig;
use crate::SlotRunSpec;

pub(super) fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// `env … git -c …` prefix applying the same hardening as the coordinator's local host git
/// ([`locktender_git::HOST_GIT_ENV`], [`locktender_git::HOST_GIT_CONFIG`]) to every git command the worker script
/// runs against its `bare.git` and slot worktrees.
fn host_git_shell() -> String {
    let mut s = String::from("env");
    for (k, v) in locktender_git::HOST_GIT_ENV {
        s.push(' ');
        s.push_str(&shell_single_quote(&format!("{k}={v}")));
    }
    s.push_str(" git");
    for kv in locktender_git::HOST_GIT_CONFIG {
        s.push_str(" -c ");
        s.push_str(&shell_single_quote(kv));
    }
    s
}

/// Largest JUnit XML pulled back from a worker; anything larger is dropped, never buffered.
pub(super) const MAX_REMOTE_JUNIT_BYTES: u64 = 16 * 1024 * 1024;

/// Creates the worker's slots dir and `bare.git`.
pub(super) fn init_script(remote_root_str: &str) -> String {
    let remote_bare_q = shell_single_quote(&format!("{remote_root_str}/bare.git"));
    let remote_slots_q = shell_single_quote(&format!("{remote_root_str}/slots"));
    format!(
        "set -eu\n\
         mkdir -p {remote_slots_q}\n\
         if [ ! -f {remote_bare_q}/HEAD ]; then {host_git} init --bare --quiet {remote_bare_q}; fi\n",
        host_git = host_git_shell(),
    )
}

/// Stops the run's systemd scope and process group and removes its pgid file.
pub(super) fn cleanup_script(
    node: &RemoteSlotNodeConfig,
    unit_name: &str,
    pgid_file: &str,
) -> String {
    let root_q = shell_single_quote(&node.remote_root.to_string_lossy());
    let unit_q = shell_single_quote(&format!("{unit_name}.scope"));
    let pgid_q = shell_single_quote(pgid_file);
    format!(
        "set +e\n\
         mkdir -p {root_q} 2>/dev/null\n\
         if command -v systemctl >/dev/null 2>&1; then systemctl --user stop {unit_q} >/dev/null 2>&1; fi\n\
         if [ -f {pgid_q} ]; then\n\
           PG=$(cat {pgid_q} 2>/dev/null | tr -d '[:space:]')\n\
           if [ -n \"$PG\" ] && [ \"$PG\" -gt 1 ] 2>/dev/null; then\n\
             kill -TERM -\"$PG\" >/dev/null 2>&1 || kill -TERM \"$PG\" >/dev/null 2>&1\n\
             sleep 0.15\n\
             kill -KILL -\"$PG\" >/dev/null 2>&1 || kill -KILL \"$PG\" >/dev/null 2>&1\n\
           fi\n\
           rm -f {pgid_q}\n\
         fi\n"
    )
}

/// Prints the run's JUnit report, if any, and removes it.
///
/// Regular files only (never a symlink to `/dev/zero` or a host file), read at
/// most one byte past the cap so an oversized report is detected, not buffered.
pub(super) fn fetch_junit_script(remote_junit: &str) -> String {
    let remote_junit_q = shell_single_quote(remote_junit);
    format!(
        "if [ -f {remote_junit_q} ] && [ ! -L {remote_junit_q} ]; then head -c {} {remote_junit_q}; fi; rm -f {remote_junit_q}\n",
        MAX_REMOTE_JUNIT_BYTES + 1
    )
}

/// Values of the execution script besides those taken from the run's [`SlotRunSpec`].
pub(super) struct ExecScriptContext<'a> {
    pub(super) remote_root: &'a str,
    pub(super) pgid_file: &'a str,
    pub(super) remote_junit: &'a str,
    pub(super) unit_name: &'a str,
    pub(super) cmd_str: &'a str,
    pub(super) preserve_caches: &'a [String],
    pub(super) enforce_cgroup: bool,
    pub(super) cores_val: u32,
}

/// Checks out the tested commit in the worker's slot worktree, preserving caches, and runs the
/// CI command there.
pub(super) fn exec_script(spec: &SlotRunSpec, run: &ExecScriptContext<'_>) -> String {
    let remote_root_str = run.remote_root;
    let remote_bare_q = shell_single_quote(&format!("{remote_root_str}/bare.git"));
    let scope_q = shell_single_quote(spec.scope.as_deref().unwrap_or("global"));
    let profile_label = match spec.profile {
        RunProfile::Full => "full",
        RunProfile::Fast => "fast",
    };
    let slot_dir = format!("{remote_root_str}/slots/slot-{}", spec.slot);
    let slot_dir_q = shell_single_quote(&slot_dir);
    let pgid_file_q = shell_single_quote(run.pgid_file);
    let remote_junit_q = shell_single_quote(run.remote_junit);

    let primary_cache_check = primary_cache_check(&slot_dir, run.preserve_caches);
    let clean_excludes = run
        .preserve_caches
        .iter()
        .map(|c| format!("-e {}", shell_single_quote(c)))
        .collect::<Vec<_>>()
        .join(" ");
    let caches_q = run
        .preserve_caches
        .iter()
        .map(|c| shell_single_quote(c))
        .collect::<Vec<_>>()
        .join(" ");
    // Same layout as `GitEngine::prepare_slot_worktree_for_ci` (see `locktender_git::CACHE_NS_DIR`).
    let namespace = CacheNamespace::from_trusted(spec.trusted);
    let ns_root_q = shell_single_quote(&format!(
        "{remote_root_str}/slots/{}/slot-{}",
        locktender_git::CACHE_NS_DIR,
        spec.slot
    ));
    let untrusted_env = untrusted_env(spec.trusted);

    let cores_val = run.cores_val;
    let ram_val = spec.allocated_ram_mb.unwrap_or(4096);
    let q_tests_q = shell_single_quote(&spec.quarantined_tests.join("\n"));
    let user_cmd_q = shell_single_quote(run.cmd_str);
    let sha_q = shell_single_quote(spec.commit_sha.as_str());
    let base_q = shell_single_quote(spec.base_sha.as_str());
    let cgroup_prefix = if run.enforce_cgroup {
        cgroup_prefix(run.unit_name, cores_val, ram_val, &user_cmd_q)
    } else {
        String::new()
    };

    // Trust namespaces: when the namespace occupying the worktree (`$NS/mode`, outside it)
    // differs from `WANT`, then BEFORE anything of the new tree is checked out its caches are
    // parked under `$NS/<occupant>/tree` (discarded if unknown) and `git clean -ffdx` runs with
    // no excludes; after the checkout `WANT`'s parked caches move back in. Caches whose parent
    // resolves outside the worktree (planted/tracked symlinks) are never moved, and their
    // parent dirs are created without following symlinks (`mkparents`).
    format!(
        "set -eu\n\
         NS={ns_root_q}\n\
         WANT={want}\n\
         mkdir -p \"$NS/$WANT/cache\"\n\
         CUR=$(cat \"$NS/mode\" 2>/dev/null || true)\n\
         case \"$CUR\" in trusted|untrusted) ;; *) CUR=unknown ;; esac\n\
         if [ \"$CUR\" != \"$WANT\" ]; then rm -f \"$NS/mode\"; fi\n\
         if {primary_cache_check}; then WARMTH=warm; else WARMTH=cold; fi\n\
         inside() {{ P=$(cd \"$(dirname \"$1\")\" 2>/dev/null && pwd -P) || return 1; case \"$P/\" in \"$SLOT_REAL\"/*) return 0 ;; esac; return 1; }}\n\
         mkparents() {{ M=\"$SLOT_REAL\"; R=$(dirname \"$1\"); [ \"$R\" = . ] && return 0; OIFS=$IFS; IFS=/; set -f; for part in $R; do [ -n \"$part\" ] || continue; M=\"$M/$part\"; if [ -L \"$M\" ] || {{ [ -e \"$M\" ] && [ ! -d \"$M\" ]; }}; then IFS=$OIFS; set +f; return 1; fi; [ -d \"$M\" ] || mkdir \"$M\" || {{ IFS=$OIFS; set +f; return 1; }}; done; IFS=$OIFS; set +f; return 0; }}\n\
         ADMIN=\"\"\n\
         if [ -d {slot_dir_q} ] && [ ! -L {slot_dir_q} ]; then\n\
           SLOT_REAL=$(cd {slot_dir_q} && pwd -P)\n\
           for d in {remote_bare_q}/worktrees/*; do\n\
             if [ -f \"$d/gitdir\" ] && [ \"$(cat \"$d/gitdir\")\" = \"$SLOT_REAL/.git\" ]; then ADMIN=$(cd \"$d\" && pwd -P); fi\n\
           done\n\
         fi\n\
         hg() {{ {host_git} \"$@\"; }}\n\
         g() {{ hg --git-dir=\"$ADMIN\" --work-tree={slot_dir_q} \"$@\"; }}\n\
         if [ -z \"$ADMIN\" ]; then\n\
           rm -rf {slot_dir_q}\n\
           hg --git-dir={remote_bare_q} worktree prune >/dev/null 2>&1 || true\n\
           hg --git-dir={remote_bare_q} worktree add --quiet --detach --force {slot_dir_q} {sha_q}\n\
         else\n\
           rm -rf {slot_dir_q}/.git\n\
           ( set -C; printf 'gitdir: %s\\n' \"$ADMIN\" > {slot_dir_q}/.git )\n\
           cd {slot_dir_q}\n\
           if [ \"$CUR\" != \"$WANT\" ]; then\n\
             if [ \"$CUR\" != unknown ]; then\n\
               for c in {caches_q}; do\n\
                 if inside \"$SLOT_REAL/$c\" && [ -e \"$SLOT_REAL/$c\" ] && [ ! -L \"$SLOT_REAL/$c\" ]; then\n\
                   rm -rf \"$NS/$CUR/tree/$c\"; mkdir -p \"$(dirname \"$NS/$CUR/tree/$c\")\"; mv \"$SLOT_REAL/$c\" \"$NS/$CUR/tree/$c\"\n\
                 fi\n\
               done\n\
             fi\n\
             g clean -ffdx -q\n\
           fi\n\
           HEAD_NOW=$(g rev-parse HEAD 2>/dev/null || true)\n\
           if [ \"$HEAD_NOW\" != {sha_q} ]; then\n\
             g checkout --quiet --detach --force {sha_q}\n\
           else\n\
             g checkout --quiet -- . || true\n\
           fi\n\
           if [ \"$CUR\" = \"$WANT\" ]; then\n\
             g clean -ffdx -q {clean_excludes}\n\
           else\n\
             g clean -ffdx -q\n\
           fi\n\
         fi\n\
         SLOT_REAL=$(cd {slot_dir_q} && pwd -P)\n\
         if [ \"$CUR\" != \"$WANT\" ]; then\n\
           for c in {caches_q}; do\n\
             if [ -e \"$NS/$WANT/tree/$c\" ] || [ -L \"$NS/$WANT/tree/$c\" ]; then\n\
               if mkparents \"$c\" && inside \"$SLOT_REAL/$c\" && [ ! -e \"$SLOT_REAL/$c\" ] && [ ! -L \"$SLOT_REAL/$c\" ]; then mv \"$NS/$WANT/tree/$c\" \"$SLOT_REAL/$c\"; fi\n\
             fi\n\
           done\n\
           if {primary_cache_check}; then WARMTH=warm; else WARMTH=cold; fi\n\
         fi\n\
         rm -f \"$NS/mode\"\n\
         ( set -C; printf '%s' \"$WANT\" > \"$NS/mode\" )\n\
         echo \"[locktender:remote-warmth] $WARMTH\"\n\
         rm -f {remote_junit_q}\n\
         cd {slot_dir_q}\n\
         {untrusted_env}\
         export LOCKTENDER_TRUSTED={trusted_flag}\n\
         export LOCKTENDER_CACHE_NAMESPACE=$WANT\n\
         export LOCKTENDER_CACHE_DIR=\"$NS/$WANT/cache\"\n\
         export LOCKTENDER_SLOT_ID={slot}\n\
         export LOCKTENDER_BATCH_ID={batch}\n\
         export LOCKTENDER_PROFILE={profile_label}\n\
         export LOCKTENDER_SCOPE={scope_q}\n\
         export LOCKTENDER_BASE_SHA={base_q}\n\
         export LOCKTENDER_COMMIT_SHA={sha_q}\n\
         export LOCKTENDER_ATTEMPT={attempt}\n\
         export LOCKTENDER_SLOT_WARMTH=\"$WARMTH\"\n\
         export LOCKTENDER_SLOT_CORES={cores_val}\n\
         export LOCKTENDER_SLOT_RAM_MB={ram_val}\n\
         export LOCKTENDER_JUNIT_PATH={remote_junit_q}\n\
         export LOCKTENDER_DOCKER_PROJECT=locktender_slot_{slot}\n\
         export LOCKTENDER_CGROUP_ENFORCED=0\n\
         export LOCKTENDER_QUARANTINED_TESTS={q_tests_q}\n\
         LOCKTENDER_PGID_FILE={pgid_file_q}\n\
         echo $$ > \"$LOCKTENDER_PGID_FILE\"\n\
         trap 'rm -f \"$LOCKTENDER_PGID_FILE\"' EXIT\n\
         set +e\n\
         {cgroup_prefix}/bin/sh -c {user_cmd_q}\n\
         exit $?\n",
        host_git = host_git_shell(),
        slot = spec.slot,
        batch = spec.batch_id,
        attempt = spec.attempt,
        want = namespace.as_str(),
        trusted_flag = u8::from(spec.trusted),
    )
}

/// Shell condition telling a warm slot: its worktree and first preserved cache are populated.
fn primary_cache_check(slot_dir: &str, preserve_caches: &[String]) -> String {
    let slot_dir_q = shell_single_quote(slot_dir);
    let primary_cache = preserve_caches.first().cloned().unwrap_or_default();
    if primary_cache.is_empty() {
        format!("[ -e {slot_dir_q}/.git ]")
    } else {
        let pc_q = shell_single_quote(&format!("{slot_dir}/{primary_cache}"));
        format!(
            "[ -e {slot_dir_q}/.git ] && [ -d {pc_q} ] && [ -n \"$(ls -A {pc_q} 2>/dev/null)\" ]"
        )
    }
}

/// Drops shared-cache settings of the worker's environment for untrusted runs.
fn untrusted_env(trusted: bool) -> String {
    if trusted {
        String::new()
    } else {
        let overrides = crate::UNTRUSTED_CACHE_ENV_OVERRIDES
            .iter()
            .map(|(k, v)| format!("export {k}={}\n", shell_single_quote(v)))
            .collect::<String>();
        format!(
            "for v in $(env | sed -n 's/^\\(SCCACHE_[A-Za-z0-9_]*\\)=.*/\\1/p'); do unset \"$v\"; done\n\
             unset CARGO_TARGET_DIR CARGO_BUILD_TARGET_DIR CARGO_BUILD_RUSTC_WRAPPER CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER\n\
             {overrides}"
        )
    }
}

/// Runs the command in a resource-limited `systemd-run` scope where the worker supports it.
fn cgroup_prefix(unit_name: &str, cores_val: u32, ram_val: u64, user_cmd_q: &str) -> String {
    let quota_pct = cores_val.max(1).saturating_mul(100);
    let max_mb = ram_val.max(256);
    let high_mb = ((max_mb as f64) * 0.90).round() as u64;
    format!(
        "if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --quiet --scope --collect -- /bin/true >/dev/null 2>&1; then \
           export LOCKTENDER_CGROUP_ENFORCED=1; \
           systemd-run --user --quiet --scope --collect --unit={} -p CPUQuota={quota_pct}% -p MemoryHigh={}M -p MemoryMax={max_mb}M -- /bin/sh -c {user_cmd_q}; \
           exit $?; \
         fi; ",
        shell_single_quote(unit_name),
        high_mb.max(192),
    )
}
