#!/usr/bin/env bun
/**
 * Locktender Reference Event Plugin for Antigravity (`agy`), Claude Code, or Codex (`RFC 0008`).
 *
 * Reads `PluginEventEnvelope` JSON v1 from `stdin` and dispatches follow-up CLI prompts
 * (e.g., waking an agent worktree on `pr.rejected` or filing a flake-fix task on `flaky.quarantined`).
 * See `./README.md` for configuration and environment variables.
 */

import { envOr, runEventPlugin } from "../../sdk/ts/locktender-plugin.ts";

await runEventPlugin(async (env) => {
  const driver = envOr("LOCKTENDER_AGENT_DRIVER", "log_only");
  const workdir = envOr("LOCKTENDER_AGENT_WORKDIR", ".");
  const prompt = `${env.subject}\n\n${env.markdown_body}`;

  let cmd: string[] | null = null;
  switch (driver) {
    case "claude":
      cmd = ["claude", "-p", prompt];
      break;
    case "codex":
      cmd = ["codex", "exec", prompt];
      break;
    case "agy":
      cmd = ["agy", "chat", "--message", prompt];
      break;
    default:
      console.error(`[locktender-plugin-agent-cli] event=${env.event} subject=${env.subject}`);
      return;
  }

  const proc = Bun.spawn(cmd, {
    cwd: workdir,
    stdin: "ignore",
    stdout: "inherit",
    stderr: "pipe",
  });
  const code = await proc.exited;
  if (code !== 0) {
    const err = await new Response(proc.stderr).text();
    throw new Error(`${driver} exited ${code}: ${err.trim()}`);
  }
});
