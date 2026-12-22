//! End-to-end `PluginHost` tests over real subprocesses and a local webhook listener.

use super::*;
use crate::plugins::sample_event_envelope;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use tempfile::TempDir;

#[tokio::test]
async fn reference_orca_plugin_script_and_policy_gate_work_over_json_stdin() {
    let tmp = TempDir::new().unwrap();
    let fake_orca = tmp.path().join("fake-orca.sh");
    let captured_args = tmp.path().join("orca_args.txt");
    let captured_body = tmp.path().join("orca_body.txt");

    std::fs::write(
        &fake_orca,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\ncat > \"{}\"\necho '{{\"messageId\":\"msg_plugin_1\"}}'\n",
            captured_args.display(),
            captured_body.display(),
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_orca).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_orca, perms).unwrap();

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let orca_plugin_script = repo_root.join("plugins/orca/index.ts");

    let mut env = BTreeMap::new();
    env.insert(
        "LOCKTENDER_ORCA_BIN".into(),
        fake_orca.to_string_lossy().into_owned(),
    );
    env.insert("LOCKTENDER_ORCA_FROM".into(), "term_pf_plugin".into());
    env.insert("LOCKTENDER_ORCA_TO".into(), "run:run_target_42".into());

    let host = PluginHost::new(vec![
        PluginSpec {
            name: "orca-script".into(),
            events: vec!["batch.landed".into(), "pr.rejected".into()],
            mode: PluginMode::AsyncEvent,
            cmd: Some(orca_plugin_script.to_string_lossy().into_owned()),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: vec!["LOCKTENDER_ORCA_TO".into()],
            env,
            timeout_secs: 10,
            on_error: PluginErrorPolicy::Warn,
        },
        PluginSpec {
            name: "friday-freeze".into(),
            events: vec!["pre_land".into()],
            mode: PluginMode::PolicyGate,
            cmd: Some(
                "cat >/dev/null && printf '{\"allow\":false,\"reason\":\"Friday deploy freeze\"}'"
                    .into(),
            ),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: Vec::new(),
            env: BTreeMap::new(),
            timeout_secs: 5,
            on_error: PluginErrorPolicy::Deny,
        },
    ]);

    let landed = PluginEventEnvelope {
        schema_version: 1,
        event: "batch.landed".into(),
        timestamp: 1_765_942_000,
        repo: "acme/app".into(),
        target_branch: "main".into(),
        priority: "high".into(),
        subject: "[locktender:landed] batch #9 -> main a1b2c3d4".into(),
        markdown_body: "Landed branches:\n- `feat/go-api`\n- quotes \"ok\" & $SAFE".into(),
        payload: serde_json::json!({ "batch_id": 9, "branches": ["feat/go-api"] }),
    };

    let count = host.emit_event(&landed).await;
    assert_eq!(count, 1);

    let args = std::fs::read_to_string(&captured_args).unwrap();
    assert!(args.contains("run:run_target_42"));
    assert!(args.contains("term_pf_plugin"));
    assert!(args.contains("[locktender:landed] batch #9 -> main a1b2c3d4"));
    let body = std::fs::read_to_string(&captured_body).unwrap();
    assert!(body.contains("`feat/go-api`"));
    assert!(body.contains("$SAFE"));

    let gate_env = PluginEventEnvelope {
        event: "pre_land".into(),
        ..landed
    };
    let verdict = host.evaluate_policy_gate(&gate_env).await;
    assert!(!verdict.allow);
    assert_eq!(verdict.reason.as_deref(), Some("Friday deploy freeze"));
}

#[tokio::test]
async fn conflict_router_separates_agent_auto_rebase_from_human_notifications() {
    let tmp = tempfile::TempDir::new().unwrap();
    let agent_out = tmp.path().join("agent_rebase.txt");
    let human_out = tmp.path().join("human_notify.txt");

    let repo_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let router_script = repo_root.join("plugins/conflict-router/index.ts");

    let mut env = BTreeMap::new();
    env.insert(
        "LOCKTENDER_AGENT_CONFLICT_CMD".into(),
        format!(
            "printf 'AGENT:%s:%s\\n' \"$LOCKTENDER_AUTHOR\" \"$LOCKTENDER_BRANCH\" >> \"{}\"",
            agent_out.display()
        ),
    );
    env.insert(
        "LOCKTENDER_HUMAN_NOTIFY_CMD".into(),
        format!("cat >> \"{}\"", human_out.display()),
    );

    let host = PluginHost::new(vec![PluginSpec {
        name: "conflict-router".into(),
        events: vec!["pr.conflict".into()],
        mode: PluginMode::AsyncEvent,
        cmd: Some(router_script.to_string_lossy().into_owned()),
        webhook_url: None,
        headers: BTreeMap::new(),
        body_template: None,
        required_env: Vec::new(),
        env,
        timeout_secs: 5,
        on_error: PluginErrorPolicy::Warn,
    }]);

    // 1. Agent branch (`agent/feat-auth` by `claude-bot`) -> triggers `LOCKTENDER_AGENT_CONFLICT_CMD`, NOT human notify!
    let agent_conflict = PluginEventEnvelope {
        schema_version: 1,
        event: "pr.conflict".into(),
        timestamp: 1_765_950_000,
        repo: "corp/app".into(),
        target_branch: "main".into(),
        priority: "normal".into(),
        subject: "[locktender:conflict] agent/feat-auth".into(),
        markdown_body: "conflict".into(),
        payload: serde_json::json!({
            "pr": 11,
            "branch": "agent/feat-auth",
            "author": "claude-bot",
            "conflicting_files": ["src/auth.rs"],
        }),
    };
    assert_eq!(
        host.emit_event_with_aliases(&agent_conflict, &["pr.rejected"])
            .await,
        1
    );
    assert!(agent_out.exists());
    assert!(!human_out.exists());
    assert!(
        std::fs::read_to_string(&agent_out)
            .unwrap()
            .contains("AGENT:claude-bot:agent/feat-auth")
    );

    // 2. Human branch (`feature/payments` by `alice`) -> notifies human with @alice & file list, never touches agent hook!
    let human_conflict = PluginEventEnvelope {
        payload: serde_json::json!({
            "pr": 12,
            "branch": "feature/payments",
            "author": "alice",
            "conflicting_files": ["src/billing/invoice.rs", "Cargo.lock"],
        }),
        ..agent_conflict
    };
    assert_eq!(
        host.emit_event_with_aliases(&human_conflict, &["pr.rejected"])
            .await,
        1
    );
    let human_msg = std::fs::read_to_string(&human_out).unwrap();
    assert!(human_msg.contains("@alice"));
    assert!(human_msg.contains("src/billing/invoice.rs"));
    assert!(human_msg.contains("git merge origin/main"));
}

#[tokio::test]
async fn policy_gate_fails_closed_on_empty_or_corrupt_stdout_and_timeout_kills_process_group() {
    let tmp = tempfile::TempDir::new().unwrap();
    let pid_file = tmp.path().join("plugin_grandchild.pid");

    let host = PluginHost::new(vec![
        PluginSpec {
            name: "corrupt-deny-gate".into(),
            events: vec!["pre_land".into()],
            mode: PluginMode::PolicyGate,
            cmd: Some("cat >/dev/null && printf 'NOT_JSON'".into()),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: Vec::new(),
            env: BTreeMap::new(),
            timeout_secs: 2,
            on_error: PluginErrorPolicy::Deny,
        },
        PluginSpec {
            name: "hung-async-plugin".into(),
            events: vec!["batch.started".into()],
            mode: PluginMode::AsyncEvent,
            cmd: Some(format!(
                "cat >/dev/null && (sleep 30 & echo $! > \"{}\") && sleep 30",
                pid_file.display()
            )),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: Vec::new(),
            env: BTreeMap::new(),
            timeout_secs: 1,
            on_error: PluginErrorPolicy::Warn,
        },
    ]);

    let gate_env = PluginEventEnvelope {
        schema_version: 1,
        event: "pre_land".into(),
        timestamp: 100,
        repo: "corp/app".into(),
        target_branch: "main".into(),
        priority: "normal".into(),
        subject: "pre_land".into(),
        markdown_body: String::new(),
        payload: serde_json::json!({}),
    };
    let verdict = host.evaluate_policy_gate(&gate_env).await;
    assert!(
        !verdict.allow,
        "PolicyGate with on_error=Deny MUST fail-closed on invalid/empty JSON stdout"
    );

    let async_env = PluginEventEnvelope {
        event: "batch.started".into(),
        ..gate_env
    };
    let start = std::time::Instant::now();
    host.spawn_event(async_env);
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "spawn_event must never block the caller"
    );
    host.flush().await;

    let grandchild_pid: i32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
    assert!(
        !alive,
        "timed-out plugin process group and grandchildren must be killed"
    );
}

#[tokio::test]
async fn declarative_webhook_expands_headers_and_json_escapes_body_template() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(String::new()));
    let captured_srv = Arc::clone(&captured);

    let srv = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            *captured_srv.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await;
        }
    });

    let mut env = BTreeMap::new();
    env.insert("DEMO_AUTH_TOKEN".into(), "tok-xyz-123".into());
    env.insert("DEMO_CHAT_ID".into(), "-100123456".into());
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".into(), "Bearer ${DEMO_AUTH_TOKEN}".into());

    let spec = PluginSpec {
        name: "zero-code-chat".into(),
        events: vec!["pr.conflict".into()],
        mode: PluginMode::AsyncEvent,
        cmd: None,
        webhook_url: Some(format!("http://{addr}/notify")),
        headers,
        body_template: Some(
            r#"{"chat_id":"${DEMO_CHAT_ID}","text":"{{subject}}\n{{markdown_body}}","event":"{{event}}"}"#.into(),
        ),
        required_env: vec!["DEMO_AUTH_TOKEN".into(), "DEMO_CHAT_ID".into()],
        env,
        timeout_secs: 5,
        on_error: PluginErrorPolicy::Warn,
    };
    let host = PluginHost::new(vec![spec.clone()]);
    let mut envelope = sample_event_envelope("pr.conflict", "corp/app", "main", 1_765_960_000);
    // Must NEVER expand `${DEMO_AUTH_TOKEN}` inside untrusted PR subject!
    envelope.subject = "conflict with \"quotes\" & \\slash ${DEMO_AUTH_TOKEN}".into();

    let report = host.test_plugin(&spec, &envelope).await;
    srv.await.unwrap();
    assert!(report.ok, "webhook test report failed: {:?}", report.error);

    let raw_http = captured.lock().unwrap().clone();
    assert!(
        raw_http
            .to_ascii_lowercase()
            .contains("authorization: bearer tok-xyz-123"),
        "missing expanded Authorization header in:\n{raw_http}"
    );
    let (_, body_str) = raw_http.split_once("\r\n\r\n").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(body_str)
        .unwrap_or_else(|e| panic!("body_template produced invalid JSON `{body_str}`: {e}"));
    assert_eq!(parsed["chat_id"], "-100123456");
    assert_eq!(parsed["event"], "pr.conflict");
    assert!(
        parsed["text"]
            .as_str()
            .unwrap()
            .contains("conflict with \"quotes\" & \\slash ${DEMO_AUTH_TOKEN}"),
        "untrusted subject must preserve literal ${{...}} without env expansion"
    );
}
