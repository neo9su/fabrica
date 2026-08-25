/**
 * dispatch/dispatch-dedup.ts — Idempotency guard for dispatch.
 *
 * Prevents re-dispatching the same issue/role/level combo within a 5-minute window.
 * Uses a lightweight NDJSON file with TTL-based cleanup.
 */
import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";
import { DATA_DIR } from "../setup/constants.js";

const DEDUP_FILE = "dispatch-dedup.ndjson";
const BUCKET_MS = 5 * 60_000; // 5 minutes
const DEFAULT_TTL_MS = 30 * 60_000; // 30 minutes
const ACTIVE_CLAIM_TTL_MS = 10 * 60_000; // 10 minutes safety net for in-process races
const CLAIM_DIR = "dispatch-claims";

type DedupEntry = { id: string; ts: number };
const activeClaims = new Map<string, number>();
const activeClaimPaths = new Map<string, string>();

function claimKey(workspaceDir: string, dispatchId: string): string {
  return `${workspaceDir}\u0000${dispatchId}`;
}

function dedupPath(workspaceDir: string): string {
  return path.join(workspaceDir, DATA_DIR, DEDUP_FILE);
}

function claimPath(workspaceDir: string, dispatchId: string): string {
  return path.join(workspaceDir, DATA_DIR, CLAIM_DIR, `${dispatchId}.claim`);
}

/**
 * Compute a deterministic dispatch ID.
 * Same inputs within the same 5-minute bucket produce the same ID.
 */
export function computeDispatchId(
  projectSlug: string,
  issueId: number,
  role: string,
  level: string,
  now: number = Date.now(),
): string {
  const bucket = Math.floor(now / BUCKET_MS);
  const input = `${projectSlug}:${issueId}:${role}:${level}:${bucket}`;
  return createHash("sha256").update(input).digest("hex").slice(0, 16);
}

async function readEntries(filePath: string): Promise<DedupEntry[]> {
  try {
    const content = await fs.readFile(filePath, "utf-8");
    return content
      .split("\n")
      .filter(Boolean)
      .map((line) => { try { return JSON.parse(line); } catch { return null; } })
      .filter((e): e is DedupEntry => e !== null && typeof e.id === "string");
  } catch (err: any) {
    if (err.code === "ENOENT") return [];
    throw err;
  }
}

function sweepExpiredClaims(now: number = Date.now()): void {
  for (const [key, expiresAt] of activeClaims.entries()) {
    if (expiresAt <= now) {
      activeClaims.delete(key);
      activeClaimPaths.delete(key);
    }
  }
}

/**
 * Check if a dispatch ID was already recorded.
 */
export async function isDuplicate(workspaceDir: string, dispatchId: string): Promise<boolean> {
  sweepExpiredClaims();
  if (activeClaims.has(claimKey(workspaceDir, dispatchId))) return true;
  const entries = await readEntries(dedupPath(workspaceDir));
  return entries.some((e) => e.id === dispatchId);
}

/**
 * Reserve a dispatch ID before the expensive async dispatch flow starts.
 * Returns true if the caller acquired the claim, false if another in-process
 * dispatcher already holds it or if it was already persisted.
 */
export async function claimDispatch(workspaceDir: string, dispatchId: string): Promise<boolean> {
  sweepExpiredClaims();
  const key = claimKey(workspaceDir, dispatchId);
  if (activeClaims.has(key)) return false;
  const entries = await readEntries(dedupPath(workspaceDir));
  if (entries.some((e) => e.id === dispatchId)) return false;
  const filePath = claimPath(workspaceDir, dispatchId);
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  try {
    await fs.writeFile(filePath, JSON.stringify({ pid: process.pid, ts: Date.now() }), { flag: "wx" });
    activeClaims.set(key, Date.now() + ACTIVE_CLAIM_TTL_MS);
    activeClaimPaths.set(key, filePath);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const stat = await fs.stat(filePath).catch(() => null);
    if (stat && Date.now() - stat.mtimeMs > ACTIVE_CLAIM_TTL_MS) {
      await fs.unlink(filePath).catch(() => {});
      return claimDispatch(workspaceDir, dispatchId);
    }
    return false;
  }
}

/**
 * Release an in-process claim when dispatch setup fails before the completed
 * dispatch is persisted.
 */
export function releaseDispatchClaim(workspaceDir: string, dispatchId: string): void {
  const key = claimKey(workspaceDir, dispatchId);
  const filePath = activeClaimPaths.get(key);
  activeClaims.delete(key);
  activeClaimPaths.delete(key);
  if (filePath) void fs.unlink(filePath).catch(() => {});
}

/**
 * Record a completed dispatch.
 */
export async function recordDispatch(workspaceDir: string, dispatchId: string): Promise<void> {
  const filePath = dedupPath(workspaceDir);
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const entry: DedupEntry = { id: dispatchId, ts: Date.now() };
  await fs.appendFile(filePath, JSON.stringify(entry) + "\n", "utf-8");
  const key = claimKey(workspaceDir, dispatchId);
  activeClaims.delete(key);
  activeClaimPaths.delete(key);
  await fs.unlink(claimPath(workspaceDir, dispatchId)).catch(() => {});
}

/**
 * Remove entries older than TTL.
 */
export async function cleanupExpired(workspaceDir: string, ttlMs: number = DEFAULT_TTL_MS): Promise<void> {
  const filePath = dedupPath(workspaceDir);
  const entries = await readEntries(filePath);
  const cutoff = Date.now() - ttlMs;
  const kept = entries.filter((e) => e.ts >= cutoff);
  if (kept.length < entries.length) {
    const content = kept.map((e) => JSON.stringify(e)).join("\n") + (kept.length > 0 ? "\n" : "");
    const tmpPath = filePath + ".tmp";
    await fs.writeFile(tmpPath, content, "utf-8");
    await fs.rename(tmpPath, filePath);
  }
  const claimsDir = path.join(workspaceDir, DATA_DIR, CLAIM_DIR);
  const claimEntries = await fs.readdir(claimsDir, { withFileTypes: true }).catch(() => []);
  const now = Date.now();
  await Promise.all(claimEntries
    .filter((entry) => entry.isFile() && entry.name.endsWith(".claim"))
    .map(async (entry) => {
      const claimFile = path.join(claimsDir, entry.name);
      const stat = await fs.stat(claimFile).catch(() => null);
      if (stat && now - stat.mtimeMs >= ACTIVE_CLAIM_TTL_MS) await fs.unlink(claimFile).catch(() => {});
    }));
}
