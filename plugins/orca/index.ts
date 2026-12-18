#!/usr/bin/env bun
/**
 * Locktender Reference Event-Bus Plugin for Orca (`RFC 0008` Section 2.3).
 *
 * Reads a `PluginEventEnvelope` JSON v1 object from `stdin` and delivers it to an Orca
 * coordinator run/terminal via `orca orchestration send --body-file -` (locally or over SSH).
 *
 * See `./README.md` for configuration and environment variables.
 */

import { envOr, requireEnv, runEventPlugin, shellQuote } from "../../sdk/ts/locktender-plugin.ts";

const VALID_PRIORITIES = new Set(["low", "normal", "high", "urgent"]);

await runEventPlugin(async (env) => {
  const toHandle = requireEnv("LOCKTENDER_ORCA_TO");
  const fromHandle = envOr("LOCKTENDER_ORCA_FROM", "term_locktender_ci");
  const orcaBin = envOr("LOCKTENDER_ORCA_BIN", "orca");
  const msgType = envOr("LOCKTENDER_ORCA_MSG_TYPE", "question");
  const sshHost = process.env.LOCKTENDER_ORCA_SSH_HOST?.trim() ?? "";

  const priority = VALID_PRIORITIES.has(env.priority) ? env.priority : "normal";
  const subject = env.subject || `[locktender:${env.event}]`;
  const body = env.markdown_body || JSON.stringify(env.payload ?? {}, null, 2);

  const orcaArgs = [
    orcaBin,
    "orchestration",
    "send",
    "--from",
    fromHandle,
    "--to",
    toHandle,
    "--type",
    msgType,
    "--priority",
    priority,
    "--subject",
    subject,
    "--body-file",
    "-",
  ];

  const cmd = sshHost
    ? [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        sshHost,
        orcaArgs.map(shellQuote).join(" "),
      ]
    : orcaArgs;

  const proc = Bun.spawn(cmd, {
    stdin: new Blob([`${body}\n`]),
    stdout: "pipe",
    stderr: "pipe",
  });
  const exitCode = await proc.exited;
  const stdout = await new Response(proc.stdout).text();
  const stderr = await new Response(proc.stderr).text();

  if (stdout.trim()) {
    process.stdout.write(stdout);
  }
  if (exitCode !== 0) {
    throw new Error(`orca delivery exited ${exitCode}: ${stderr.trim() || stdout.trim()}`);
  }
});
