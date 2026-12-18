#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab Open-MR Drift Watch Hook (`RFC 0008` Section 4).
 *
 * Sets `source_branch = null` (fail-closed) whenever `source_project_id` or `target_project_id` is
 * missing or differs, so Locktender stays strictly read-only on untrusted fork MRs.
 */

import { envOr, requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface GitLabMr {
  iid: number;
  title?: string;
  sha?: string | null;
  draft?: boolean;
  work_in_progress?: boolean;
  labels?: string[];
  source_branch?: string | null;
  source_project_id?: number | null;
  target_project_id?: number | null;
  author?: { username?: string } | null;
}

try {
  const apiUrl = requireEnv("GITLAB_API_URL").replace(/\/+$/, "");
  const projectId = encodeURIComponent(requireEnv("GITLAB_PROJECT_ID"));
  const token = requireEnv("GITLAB_TOKEN");
  const target = encodeURIComponent(envOr("LOCKTENDER_TARGET_BRANCH", "main"));

  const out = [];
  for (let page = 1; page <= 10; page += 1) {
    const url = `${apiUrl}/projects/${projectId}/merge_requests?state=opened&target_branch=${target}&order_by=created_at&sort=asc&per_page=100&page=${page}`;
    const resp = await fetch(url, { headers: { "PRIVATE-TOKEN": token } });
    if (!resp.ok) {
      throw new Error(`GET ${url} failed (${resp.status}): ${await resp.text()}`);
    }
    const mrs = (await resp.json()) as GitLabMr[];
    const nextPage = resp.headers.get("x-next-page")?.trim() ?? "";

    for (const mr of mrs) {
      if (mr.draft || mr.work_in_progress || !mr.sha) {
        continue;
      }
      const sameProject =
        typeof mr.source_project_id === "number" &&
        typeof mr.target_project_id === "number" &&
        mr.source_project_id === mr.target_project_id;
      out.push({
        number: mr.iid,
        title: mr.title ?? "",
        head_sha: mr.sha,
        source_branch: sameProject ? (mr.source_branch ?? null) : null,
        author: mr.author?.username ?? null,
        labels: mr.labels ?? [],
      });
    }
    if (!nextPage || mrs.length < 100) {
      break;
    }
  }
  process.stdout.write(`${JSON.stringify(out)}\n`);
} catch (err) {
  console.error(`[locktender-gitlab:list-open-mrs] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
