#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab MR Comment Hook (`RFC 0008` Section 4).
 *
 * Reads `{pr, markdown_comment}` JSON from stdin and posts a note on the target MR.
 */

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface CommentPayload {
  pr: number;
  markdown_comment?: string;
}

try {
  const apiUrl = requireEnv("GITLAB_API_URL").replace(/\/+$/, "");
  const projectId = encodeURIComponent(requireEnv("GITLAB_PROJECT_ID"));
  const token = requireEnv("GITLAB_TOKEN");

  const payload = JSON.parse((await Bun.stdin.text()).trim()) as CommentPayload;
  const iid = encodeURIComponent(String(payload.pr));

  const resp = await fetch(`${apiUrl}/projects/${projectId}/merge_requests/${iid}/notes`, {
    method: "POST",
    headers: {
      "PRIVATE-TOKEN": token,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({ body: payload.markdown_comment ?? "" }),
  });
  if (!resp.ok) {
    throw new Error(`POST MR comment failed (${resp.status}): ${await resp.text()}`);
  }
} catch (err) {
  console.error(`[locktender-gitlab:comment-mr] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
