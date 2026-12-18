#!/usr/bin/env bun
/**
 * Locktender Reference `backend = "external_ci"` Jenkins Poll Hook (`RFC 0008` Section 3).
 *
 * Exit codes: 10 = running/queued, 75 = transient Jenkins/network error (still unknown),
 * 0 = SUCCESS, 1 = FAILURE/ABORTED.
 */

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";
import {
  EXIT_STILL_RUNNING,
  EXIT_TEMPFAIL,
  TransientJenkinsError,
  jenkinsAuth,
  jenkinsFetch,
  readJenkinsJson,
  readJenkinsText,
  resolveBuildUrl,
  trimSlashes,
} from "./jenkins.ts";

interface JenkinsBuildStatus {
  building?: boolean;
  result?: string | null;
}

try {
  const auth = jenkinsAuth();
  const queueUrl = trimSlashes(requireEnv("LOCKTENDER_EXTERNAL_RUN_ID"));

  const resolved = await resolveBuildUrl(queueUrl, auth);
  if (resolved.kind === "queued") {
    process.exit(EXIT_STILL_RUNNING);
  }
  if (resolved.kind === "cancelled") {
    console.error(`[locktender-jenkins:poll] queue item ${queueUrl} was cancelled`);
    process.exit(1);
  }
  const buildUrl = resolved.url;

  const statusUrl = `${buildUrl}/api/json`;
  const buildResp = await jenkinsFetch(statusUrl, { headers: { Authorization: auth } });
  if (!buildResp.ok) {
    throw new Error(`GET ${statusUrl} failed (${buildResp.status})`);
  }
  const build = await readJenkinsJson<JenkinsBuildStatus>(buildResp, statusUrl);
  if (build.building || !build.result) {
    process.exit(EXIT_STILL_RUNNING);
  }

  // The console tail is informational: a slow/failed read must not change the verdict.
  const consoleUrl = `${buildUrl}/consoleText`;
  const consoleResp = await jenkinsFetch(consoleUrl, {
    headers: { Authorization: auth },
  }).catch(() => null);
  const text = consoleResp?.ok
    ? await readJenkinsText(consoleResp, consoleUrl).catch(() => "")
    : "";
  const tail = text.split("\n").slice(-120).join("\n");
  if (tail.trim()) {
    process.stdout.write(`${tail}\n`);
  }

  process.exit(build.result === "SUCCESS" ? 0 : 1);
} catch (err) {
  console.error(`[locktender-jenkins:poll] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(err instanceof TransientJenkinsError ? EXIT_TEMPFAIL : 1);
}
