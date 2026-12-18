#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab Linear-Merge Finalizer (`RFC 0008` Section 4).
 *
 * Reads `{prs, landed_tip, strategy}` JSON from stdin, posts a landed note on each MR,
 * strips queue labels, and closes it when `squash` or `rebase` strategies are used.
 */

import { envOr, requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface FinalizePayload {
  prs?: number[];
  landed_tip?: string;
  strategy?: string;
}

try {
  const apiUrl = requireEnv("GITLAB_API_URL").replace(/\/+$/, "");
  const projectId = encodeURIComponent(requireEnv("GITLAB_PROJECT_ID"));
  const token = requireEnv("GITLAB_TOKEN");
  const queueLabels = envOr("LOCKTENDER_QUEUE_LABELS", "mq:p0,mq:p1,mq:ready,mq:low,mq:fast");
  const targetBranch = envOr("LOCKTENDER_TARGET_BRANCH", "main");

  const payload = JSON.parse((await Bun.stdin.text()).trim()) as FinalizePayload;
  const prs = Array.isArray(payload.prs) ? payload.prs : [];
  const tip = String(payload.landed_tip ?? "");
  const strategy = String(payload.strategy ?? "squash");

  for (const pr of prs) {
    const iid = encodeURIComponent(String(pr));
    const note = [
      `<!-- locktender:landed strategy=${strategy} tip=${tip} -->`,
      `Landed onto \`${targetBranch}\` via Locktender (\`${strategy}\` strategy) in \`${tip}\`.`,
    ].join("\n");

    const noteResp = await fetch(`${apiUrl}/projects/${projectId}/merge_requests/${iid}/notes`, {
      method: "POST",
      headers: {
        "PRIVATE-TOKEN": token,
        "Content-Type": "application/x-www-form-urlencoded",
      },
      body: new URLSearchParams({ body: note }),
    });
    if (!noteResp.ok) {
      throw new Error(`POST finalize note for !${iid} failed (${noteResp.status})`);
    }

    const closeResp = await fetch(`${apiUrl}/projects/${projectId}/merge_requests/${iid}`, {
      method: "PUT",
      headers: {
        "PRIVATE-TOKEN": token,
        "Content-Type": "application/x-www-form-urlencoded",
      },
      body: new URLSearchParams({
        remove_labels: queueLabels,
        state_event: "close",
      }),
    });
    if (!closeResp.ok) {
      throw new Error(`PUT close MR !${iid} failed (${closeResp.status})`);
    }
  }
} catch (err) {
  console.error(`[locktender-gitlab:finalize-mr] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
