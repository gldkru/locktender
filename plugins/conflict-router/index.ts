#!/usr/bin/env bun
/**
 * Locktender Reference Conflict Router for Mixed Human + Agent Teams (`RFC 0008`).
 *
 * Subscribes to `events = ["pr.conflict"]` in `locktender.toml`.
 * Routes merge conflicts safely without ever mutating human-owned Git branches.
 * See `./README.md` for configuration and environment variables.
 */

import {
  envOr,
  globMatch,
  type PrConflictPayload,
  runEventPlugin,
} from "../../sdk/ts/locktender-plugin.ts";

await runEventPlugin(async (env, rawJson) => {
  const payload = (env.payload ?? {}) as Partial<PrConflictPayload>;
  const pr = String(payload.pr ?? "");
  const branch = String(payload.branch ?? "");
  const author = String(payload.author || "unknown");
  const files = Array.isArray(payload.conflicting_files) ? payload.conflicting_files : [];
  const filesList = files.length > 0 ? files.join(", ") : "(tree conflict)";

  const patterns = envOr(
    "LOCKTENDER_AGENT_PATTERNS",
    "agent/*,bot,*-bot,orca*,claude*,codex*,agy*",
  )
    .split(",")
    .map((p) => p.trim())
    .filter(Boolean);

  const isAgent = patterns.some(
    (pat) => globMatch(author, pat) || globMatch(branch, pat),
  );

  const humanMsg = [
    `[Locktender] Merge conflict on ${env.repo} #${pr} (\`${branch}\`, author: @${author})`,
    `Conflicting files: ${filesList}`,
    "Resolve locally:",
    `  git fetch origin ${env.target_branch} && git checkout ${branch} && git merge origin/${env.target_branch}`,
  ].join("\n");

  const childEnv: Record<string, string | undefined> = {
    ...process.env,
    LOCKTENDER_PR: pr,
    LOCKTENDER_BRANCH: branch,
    LOCKTENDER_AUTHOR: author,
    LOCKTENDER_TARGET: env.target_branch,
    LOCKTENDER_CONFLICT_FILES: filesList,
    LOCKTENDER_HUMAN_TEXT: humanMsg,
  };

  if (isAgent) {
    const agentCmd = process.env.LOCKTENDER_AGENT_CONFLICT_CMD?.trim();
    if (!agentCmd) {
      console.error(
        `[locktender-conflict-router] route=agent author=${author} branch=${branch} files=${filesList}`,
      );
      return;
    }
    const proc = Bun.spawn(["/bin/sh", "-c", agentCmd], {
      stdin: new Blob([`${rawJson}\n`]),
      stdout: "inherit",
      stderr: "pipe",
      env: childEnv,
    });
    const code = await proc.exited;
    if (code !== 0) {
      const err = await new Response(proc.stderr).text();
      throw new Error(`LOCKTENDER_AGENT_CONFLICT_CMD exited ${code}: ${err.trim()}`);
    }
    return;
  }

  const webhookUrl = process.env.LOCKTENDER_HUMAN_WEBHOOK_URL?.trim();
  const notifyCmd = process.env.LOCKTENDER_HUMAN_NOTIFY_CMD?.trim();

  if (webhookUrl) {
    const resp = await fetch(webhookUrl, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ text: humanMsg }),
    });
    if (!resp.ok) {
      throw new Error(`LOCKTENDER_HUMAN_WEBHOOK_URL returned ${resp.status}: ${await resp.text()}`);
    }
  }

  if (notifyCmd) {
    const proc = Bun.spawn(["/bin/sh", "-c", notifyCmd], {
      stdin: new Blob([`${humanMsg}\n`]),
      stdout: "inherit",
      stderr: "pipe",
      env: childEnv,
    });
    const code = await proc.exited;
    if (code !== 0) {
      const err = await new Response(proc.stderr).text();
      throw new Error(`LOCKTENDER_HUMAN_NOTIFY_CMD exited ${code}: ${err.trim()}`);
    }
  }

  if (!webhookUrl && !notifyCmd) {
    console.error(
      `[locktender-conflict-router] route=human author=${author} branch=${branch} files=${filesList}`,
    );
  }
});
