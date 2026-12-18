/**
 * Locktender Zero-Dependency TypeScript + Bun Plugin SDK (`RFC 0008`).
 *
 * Works directly via `#!/usr/bin/env bun` during development/spike AND compiles
 * into a single self-contained native binary via `bun build --compile` for
 * ultra-headless runner nodes without any JS/Python runtime installed.
 */

export type PluginPriority = "low" | "normal" | "high" | "urgent";

export interface BatchStartedPayload {
  batch_id: number;
  slot: number;
  scope: string;
  profile: "full" | "fast";
  warmth: "cold" | "warm" | string;
  attempt: number;
  commit_sha: string;
}

export interface BatchLandedPayload {
  batch_id: number;
  new_main_sha: string;
  prs: number[];
  branches: string[];
  quarantine_hits: string[];
}

export interface BatchLandRejectedPayload {
  batch_id: number;
  target_branch: string;
  prs: number[];
  branches: string[];
  detail: string;
}

export type RejectionReason =
  | { MergeConflict: { conflicting_files: string[] } }
  | { CiFailed: { log_tail: string } };

export interface PrRejectedConflictPayload {
  pr: number;
  branch: string;
  author: string | null;
  kind: "conflict";
  conflicting_files: string[];
  reason: { MergeConflict: { conflicting_files: string[] } };
}

export interface OpenPrConflictPayload {
  pr: number;
  branch: string;
  author: string | null;
  kind: "open_pr_conflict";
  conflicting_files: string[];
}

export type PrConflictPayload = PrRejectedConflictPayload | OpenPrConflictPayload;

export interface PrCiFailedPayload {
  pr: number;
  branch: string;
  author: string | null;
  kind: "gate_failed";
  conflicting_files: null;
  reason: { CiFailed: { log_tail: string } };
}

export type PrRejectedPayload = PrRejectedConflictPayload | PrCiFailedPayload;

export interface OpenPrAutoUpdatedPayload {
  pr: number;
  branch: string;
  author: string | null;
  old_head_sha: string;
  new_head_sha: string;
  healed_files: string[];
  resolvers: string[];
}

export interface FlakyQuarantinedPayload {
  test_id: string;
  total_flakes: number;
  reason: string | null;
  last_load1: number;
  warmth: "cold" | "warm" | string;
  branches: string[];
  log_path: string | null;
  quarantine_ttl_hours: number;
}

export interface MainFlakePayload {
  test_id: string;
  status: string;
  distinct_batches: number;
  batch_ids: number[];
  branches: string[];
  quarantined_until: number | null;
  last_log_excerpt: string | null;
  last_log_path: string | null;
}

export interface MainFlakeResolvedPayload {
  test_id: string;
  distinct_batches: number;
  quarantine_ended: boolean;
  reason: string;
}

export interface ConfigAdvicePayload {
  advice: Array<{
    code: string;
    severity: string;
    summary: string;
    recommended_toml: string;
  }>;
}

export interface PreLandPayload {
  batch_id: number;
  expected_base: string;
  new_tip: string;
  prs: number[];
  branches: string[];
}

export interface PluginPingPayload {
  ping?: boolean;
  [key: string]: unknown;
}

export interface PluginEventEnvelope<TPayload = Record<string, unknown>> {
  schema_version: 1;
  event: string;
  timestamp: number;
  repo: string;
  target_branch: string;
  priority: PluginPriority;
  subject: string;
  markdown_body: string;
  payload: TPayload;
}

export type KnownPluginEnvelope =
  | (PluginEventEnvelope<BatchStartedPayload> & { event: "batch.started" })
  | (PluginEventEnvelope<BatchLandedPayload> & { event: "batch.landed" })
  | (PluginEventEnvelope<BatchLandRejectedPayload> & { event: "batch.land_rejected" })
  | (PluginEventEnvelope<PrConflictPayload> & { event: "pr.conflict" })
  | (PluginEventEnvelope<PrCiFailedPayload> & { event: "pr.ci_failed" })
  | (PluginEventEnvelope<OpenPrAutoUpdatedPayload> & { event: "open_pr.auto_updated" })
  | (PluginEventEnvelope<FlakyQuarantinedPayload> & { event: "flaky.quarantined" })
  | (PluginEventEnvelope<MainFlakePayload> & { event: "flaky.main_flake" })
  | (PluginEventEnvelope<MainFlakeResolvedPayload> & { event: "flaky.main_flake_resolved" })
  | (PluginEventEnvelope<ConfigAdvicePayload> & { event: "config.advice" })
  | (PluginEventEnvelope<PreLandPayload> & { event: "pre_land" })
  | (PluginEventEnvelope<PluginPingPayload> & { event: "plugin.ping" });

/** Event names with a typed payload in `KnownPluginEnvelope`. */
export const KNOWN_PLUGIN_EVENTS = [
  "batch.started",
  "batch.landed",
  "batch.land_rejected",
  "pr.conflict",
  "pr.ci_failed",
  "open_pr.auto_updated",
  "flaky.quarantined",
  "flaky.main_flake",
  "flaky.main_flake_resolved",
  "config.advice",
  "pre_land",
  "plugin.ping",
] as const satisfies readonly KnownPluginEnvelope["event"][];

/** Envelope for an event this SDK version has no typed payload for (newer engine, test events). */
export type UnknownPluginEnvelope = PluginEventEnvelope<Record<string, unknown>>;

/** Any envelope a plugin can receive; narrow with `isKnownPluginEnvelope` then `switch (env.event)`. */
export type AnyPluginEnvelope = KnownPluginEnvelope | UnknownPluginEnvelope;

export function isKnownPluginEnvelope(env: AnyPluginEnvelope): env is KnownPluginEnvelope {
  return (KNOWN_PLUGIN_EVENTS as readonly string[]).includes(env.event);
}

export interface PolicyGateVerdict {
  allow: boolean;
  reason?: string | null;
}

export function requireEnv(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) {
    throw new Error(`${name} must be set in [[plugins]] env`);
  }
  return value;
}

export function envOr(name: string, fallback: string): string {
  const value = process.env[name];
  return value !== undefined && value.length > 0 ? value : fallback;
}

/** POSIX single-quote escaping for safely composing remote SSH command lines. */
export function shellQuote(arg: string): string {
  return `'${arg.replace(/'/g, `'\\''`)}'`;
}

/** Case-insensitive wildcard glob matcher (`*` and `?`) for author/branch routing. */
export function globMatch(value: string, pattern: string): boolean {
  const escaped = pattern
    .toLowerCase()
    .replace(/[.+^${}()|[\]\\]/g, "\\$&")
    .replace(/\*/g, ".*")
    .replace(/\?/g, ".");
  return new RegExp(`^${escaped}$`).test(value.toLowerCase());
}

/** Reads and validates the Locktender JSON v1 `PluginEventEnvelope` from `stdin`. */
export async function readEnvelope<T = Record<string, unknown>>(): Promise<
  PluginEventEnvelope<T>
> {
  const raw = (await Bun.stdin.text()).trim();
  if (!raw) {
    throw new Error("empty stdin: expected Locktender PluginEventEnvelope JSON v1");
  }
  const parsed = JSON.parse(raw) as PluginEventEnvelope<T>;
  if (parsed.schema_version !== 1 || typeof parsed.event !== "string") {
    throw new Error(
      `unsupported plugin envelope (schema_version=${String(parsed.schema_version)})`,
    );
  }
  return parsed;
}

/** Executes an `AsyncEvent` plugin handler with typed stdin parsing and clean error exits. */
export async function runEventPlugin(
  handler: (envelope: AnyPluginEnvelope, rawJson: string) => void | Promise<void>,
): Promise<void> {
  try {
    const raw = (await Bun.stdin.text()).trim();
    if (!raw) {
      throw new Error("empty stdin: expected Locktender PluginEventEnvelope JSON v1");
    }
    const envelope = JSON.parse(raw) as AnyPluginEnvelope;
    if (envelope.schema_version !== 1 || typeof envelope.event !== "string") {
      throw new Error(
        `unsupported plugin envelope (schema_version=${String(envelope.schema_version)})`,
      );
    }
    await handler(envelope, raw);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    console.error(`[locktender-plugin] error: ${msg}`);
    process.exit(1);
  }
}

/** Executes a synchronous `PolicyGate` (`pre_land`) plugin and prints the JSON verdict on `stdout`. */
export async function runPolicyGate(
  handler: (
    envelope: PluginEventEnvelope<PreLandPayload>,
  ) => PolicyGateVerdict | Promise<PolicyGateVerdict>,
): Promise<void> {
  try {
    const envelope = await readEnvelope<PreLandPayload>();
    const verdict = await handler(envelope);
    process.stdout.write(`${JSON.stringify(verdict)}\n`);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    console.error(`[locktender-policy-gate] error: ${msg}`);
    process.exit(1);
  }
}
