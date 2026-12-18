#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab MR Rejection Hook (`RFC 0008` Section 4).
 *
 * Reads `{pr, rejected_label, remove_labels, markdown_comment}` JSON from stdin.
 */

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface RejectPayload {
  pr: number;
  rejected_label?: string;
  remove_labels?: string[];
  markdown_comment?: string;
}

try {
  const apiUrl = requireEnv("GITLAB_API_URL").replace(/\/+$/, "");
  const projectId = encodeURIComponent(requireEnv("GITLAB_PROJECT_ID"));
  const token = requireEnv("GITLAB_TOKEN");

  const payload = JSON.parse((await Bun.stdin.text()).trim()) as RejectPayload;
  const iid = encodeURIComponent(String(payload.pr));

  const labelBody = new URLSearchParams({
    add_labels: payload.rejected_label ?? "mq:rejected",
    remove_labels: (payload.remove_labels ?? []).join(","),
  });
  const putResp = await fetch(`${apiUrl}/projects/${projectId}/merge_requests/${iid}`, {
    method: "PUT",
    headers: {
      "PRIVATE-TOKEN": token,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: labelBody,
  });
  if (!putResp.ok) {
    throw new Error(`PUT MR labels failed (${putResp.status}): ${await putResp.text()}`);
  }

  const noteResp = await fetch(`${apiUrl}/projects/${projectId}/merge_requests/${iid}/notes`, {
    method: "POST",
    headers: {
      "PRIVATE-TOKEN": token,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({ body: payload.markdown_comment ?? "" }),
  });
  if (!noteResp.ok) {
    throw new Error(`POST MR note failed (${noteResp.status}): ${await noteResp.text()}`);
  }
} catch (err) {
  console.error(`[locktender-gitlab:reject-mr] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
