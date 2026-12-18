#!/usr/bin/env bun
/**
 * Locktender Reference `forge = "external"` GitLab MR Listing Hook (`RFC 0008` Section 4).
 *
 * Outputs JSON array of `{number, title, head_sha, labels, author, is_fork}` for open non-draft MRs
 * targeting `$LOCKTENDER_TARGET_BRANCH`.
 */

import { envOr, requireEnv } from "../../sdk/ts/locktender-plugin.ts";

interface GitLabMr {
  iid: number;
  title?: string;
  sha?: string | null;
  draft?: boolean;
  work_in_progress?: boolean;
  labels?: string[];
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
        labels: mr.labels ?? [],
        author: mr.author?.username ?? null,
        is_fork: !sameProject,
      });
    }
    if (!nextPage || mrs.length < 100) {
      break;
    }
  }
  process.stdout.write(`${JSON.stringify(out)}\n`);
} catch (err) {
  console.error(`[locktender-gitlab:list-mrs] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
