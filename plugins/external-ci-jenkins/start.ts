#!/usr/bin/env bun
/**
 * Locktender Reference `backend = "external_ci"` Jenkins Trigger Hook (`RFC 0008` Section 3).
 *
 * Expects: JENKINS_URL, JENKINS_JOB, JENKINS_USER_TOKEN ("user:apitoken"), and LOCKTENDER_* env vars.
 * Prints the created Jenkins queue/build identifier on line 1 of stdout.
 */

import { envOr, requireEnv } from "../../sdk/ts/locktender-plugin.ts";

try {
  const jenkinsUrl = requireEnv("JENKINS_URL").replace(/\/+$/, "");
  const jenkinsJob = requireEnv("JENKINS_JOB");
  const userToken = requireEnv("JENKINS_USER_TOKEN");
  const commitSha = requireEnv("LOCKTENDER_COMMIT_SHA");
  const slotId = envOr("LOCKTENDER_SLOT_ID", "0");
  const stagingRef = envOr("LOCKTENDER_STAGING_REF", `refs/heads/locktender-ci/slot-${slotId}`);
  const scope = envOr("LOCKTENDER_SCOPE", "global");

  const body = new URLSearchParams({
    GIT_COMMIT: commitSha,
    GIT_REF: stagingRef,
    LOCKTENDER_SCOPE: scope,
  });

  const resp = await fetch(`${jenkinsUrl}/job/${jenkinsJob}/buildWithParameters`, {
    method: "POST",
    headers: {
      Authorization: `Basic ${Buffer.from(userToken).toString("base64")}`,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body,
    redirect: "manual",
  });

  if (resp.status >= 400) {
    throw new Error(`Jenkins trigger failed (${resp.status}): ${await resp.text()}`);
  }

  const location = resp.headers.get("location")?.trim().replace(/\/+$/, "") ?? "";
  if (!location) {
    throw new Error("Jenkins response missing Location header for queued item");
  }
  process.stdout.write(`${location}\n`);
} catch (err) {
  console.error(`[locktender-jenkins:start] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
