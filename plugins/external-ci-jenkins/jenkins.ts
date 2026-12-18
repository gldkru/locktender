import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";

import { requireEnv } from "../../sdk/ts/locktender-plugin.ts";

export const EXIT_STILL_RUNNING = 10;
export const EXIT_TEMPFAIL = 75;
const REQUEST_TIMEOUT_MS = 15_000;

export class TransientJenkinsError extends Error {}

export function jenkinsAuth(): string {
  return `Basic ${Buffer.from(requireEnv("JENKINS_USER_TOKEN")).toString("base64")}`;
}

export function trimSlashes(url: string): string {
  return url.trim().replace(/\/+$/, "");
}

export async function jenkinsFetch(url: string, init: RequestInit = {}): Promise<Response> {
  let resp: Response;
  try {
    resp = await fetch(url, { ...init, signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS) });
  } catch (err) {
    throw new TransientJenkinsError(
      `${init.method ?? "GET"} ${url}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  if (resp.status >= 500 || resp.status === 429 || resp.status === 408) {
    throw new TransientJenkinsError(`${init.method ?? "GET"} ${url} failed (${resp.status})`);
  }
  return resp;
}

/** Reads a JSON body; read errors/timeouts after the headers arrived are transient too. */
export async function readJenkinsJson<T>(resp: Response, url: string): Promise<T> {
  try {
    return (await resp.json()) as T;
  } catch (err) {
    throw new TransientJenkinsError(
      `reading ${url}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
}

/** Reads a text body; read errors/timeouts after the headers arrived are transient too. */
export async function readJenkinsText(resp: Response, url: string): Promise<string> {
  try {
    return await resp.text();
  } catch (err) {
    throw new TransientJenkinsError(
      `reading ${url}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
}

/**
 * Credentials are only ever sent to `JENKINS_URL`'s origin: queue/build URLs come from
 * Jenkins responses or local state files and must not redirect Basic Auth elsewhere.
 */
export function assertJenkinsOrigin(url: string): string {
  const expected = new URL(requireEnv("JENKINS_URL")).origin;
  let actual: string;
  try {
    actual = new URL(url).origin;
  } catch {
    throw new Error(`refusing to send Jenkins credentials to invalid URL ${JSON.stringify(url)}`);
  }
  if (actual !== expected) {
    throw new Error(
      `refusing to send Jenkins credentials to ${actual}: origin differs from JENKINS_URL (${expected})`,
    );
  }
  return url;
}

function buildUrlStatePath(): string | null {
  const junitPath = process.env.LOCKTENDER_JUNIT_PATH?.trim();
  return junitPath ? `${junitPath}.jenkins-build-url` : null;
}

export function loadPersistedBuildUrl(queueUrl: string): string | null {
  const path = buildUrlStatePath();
  if (!path || !existsSync(path)) {
    return null;
  }
  const [savedQueueUrl, buildUrl] = readFileSync(path, "utf8").split("\n");
  return savedQueueUrl === queueUrl && buildUrl ? buildUrl : null;
}

function persistBuildUrl(queueUrl: string, buildUrl: string): void {
  const path = buildUrlStatePath();
  if (path) {
    // tmp + rename: a crash mid-write must never leave a truncated URL that reads as another build.
    const tmp = `${path}.tmp-${process.pid}`;
    writeFileSync(tmp, `${queueUrl}\n${buildUrl}\n`);
    renameSync(tmp, path);
  }
}

interface JenkinsQueueItem {
  cancelled?: boolean;
  executable?: { url?: string } | null;
}

export type BuildResolution =
  | { kind: "build"; url: string }
  | { kind: "queued" }
  | { kind: "cancelled" };

export async function resolveBuildUrl(queueUrl: string, auth: string): Promise<BuildResolution> {
  assertJenkinsOrigin(queueUrl);
  const persisted = loadPersistedBuildUrl(queueUrl);
  if (persisted) {
    return { kind: "build", url: assertJenkinsOrigin(persisted) };
  }
  const itemUrl = `${queueUrl}/api/json`;
  const resp = await jenkinsFetch(itemUrl, { headers: { Authorization: auth } });
  if (!resp.ok) {
    throw new Error(`GET ${itemUrl} failed (${resp.status})`);
  }
  const item = await readJenkinsJson<JenkinsQueueItem>(resp, itemUrl);
  if (item.cancelled) {
    return { kind: "cancelled" };
  }
  const buildUrl = trimSlashes(item.executable?.url ?? "");
  if (!buildUrl) {
    return { kind: "queued" };
  }
  assertJenkinsOrigin(buildUrl);
  persistBuildUrl(queueUrl, buildUrl);
  return { kind: "build", url: buildUrl };
}
