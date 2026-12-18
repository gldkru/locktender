#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab Commit Status Hook (`RFC 0008` Section 4).
 *
 * Reads `{sha, context, status, description}` JSON from stdin.
 */

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface StatusPayload {
  sha: string;
  context: string;
  status: "pending" | "success" | "failure" | string;
  description?: string;
}

const STATE_MAP: Record<string, string> = {
  pending: "running",
  success: "success",
  failure: "failed",
};

try {
  const apiUrl = requireEnv("GITLAB_API_URL").replace(/\/+$/, "");
  const projectId = encodeURIComponent(requireEnv("GITLAB_PROJECT_ID"));
  const token = requireEnv("GITLAB_TOKEN");

  const payload = JSON.parse((await Bun.stdin.text()).trim()) as StatusPayload;
  const sha = encodeURIComponent(payload.sha);
  const body = new URLSearchParams({
    state: STATE_MAP[payload.status] ?? "running",
    name: payload.context,
    description: (payload.description ?? "").slice(0, 120),
  });

  const resp = await fetch(`${apiUrl}/projects/${projectId}/statuses/${sha}`, {
    method: "POST",
    headers: {
      "PRIVATE-TOKEN": token,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body,
  });
  if (!resp.ok) {
    throw new Error(`POST status failed (${resp.status}): ${await resp.text()}`);
  }
} catch (err) {
  console.error(`[locktender-gitlab:set-status] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
