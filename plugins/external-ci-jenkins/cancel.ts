#!/usr/bin/env bun
/**
 * Locktender Reference `backend = "external_ci"` Jenkins Cancel Hook (`RFC 0008` Section 3).
 */

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";
import { jenkinsAuth, jenkinsFetch, resolveBuildUrl, trimSlashes } from "./jenkins.ts";

try {
  const auth = jenkinsAuth();
  const queueUrl = trimSlashes(requireEnv("LOCKTENDER_EXTERNAL_RUN_ID"));

  const resolved = await resolveBuildUrl(queueUrl, auth).catch(() => null);
  if (resolved?.kind === "build") {
    await jenkinsFetch(`${resolved.url}/stop`, {
      method: "POST",
      headers: { Authorization: auth },
    }).catch(() => null);
  } else if (resolved?.kind === "queued") {
    const jenkinsUrl = trimSlashes(requireEnv("JENKINS_URL"));
    const queueId = queueUrl.match(/\/queue\/item\/(\d+)$/)?.[1];
    if (queueId) {
      await jenkinsFetch(`${jenkinsUrl}/queue/cancelItem?id=${queueId}`, {
        method: "POST",
        headers: { Authorization: auth },
      }).catch(() => null);
    }
  }
} catch (err) {
  console.error(`[locktender-jenkins:cancel] ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}
