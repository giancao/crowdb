// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { DISKDB_RPC_BASE } from '../../ports';
export const DISKDB_RPC_PORT_BASE = DISKDB_RPC_BASE;

const DIGIT_SUFFIX = /(\d+)$/;

export function nextIdFromSuffix(existingIds: (string | number)[], min = 1): string {
  let max = min - 1;

  for (const id of existingIds) {
    const raw = String(id).trim();
    if (!raw) continue;

    const match = raw.match(DIGIT_SUFFIX);
    if (!match) continue;

    const n = Number(match[1]);
    if (Number.isFinite(n)) max = Math.max(max, n);
  }

  return String(max + 1);
}

export function nextPrefixedId(existingIds: string[], prefix: string): string {
  let max = 0;
  const normalizedPrefix = prefix.toLowerCase();

  for (const id of existingIds) {
    const raw = id.trim();
    if (!raw) continue;

    const lower = raw.toLowerCase();
    if (!lower.startsWith(normalizedPrefix)) continue;

    const suffix = lower.slice(normalizedPrefix.length);
    if (!/^\d+$/.test(suffix)) continue;

    const n = Number(suffix);
    if (Number.isFinite(n)) max = Math.max(max, n);
  }

  return `${prefix}${max + 1}`;
}

export function nextNumericId(existingIds: (string | number)[], min = 1): string {
  let max = min - 1;

  for (const id of existingIds) {
    const raw = String(id).trim();
    if (!/^\d+$/.test(raw)) continue;
    const n = Number(raw);
    if (Number.isFinite(n)) max = Math.max(max, n);
  }

  return String(max + 1);
}

/// Find the minimal unused numeric id >= `min`. Unlike `nextNumericId`
/// (which returns max+1), this fills gaps: if ids 1 and 3 exist, it
/// returns 2 instead of 4.
export function minUnusedId(existingIds: (string | number)[], min = 1): string {
  const used = new Set<number>();
  for (const id of existingIds) {
    const raw = String(id).trim();
    if (!/^\d+$/.test(raw)) continue;
    const n = Number(raw);
    if (Number.isFinite(n)) used.add(n);
  }
  let candidate = min;
  while (used.has(candidate)) candidate += 1;
  return String(candidate);
}

export function extractPort(urlOrAddr?: string | null): number | null {
  const value = (urlOrAddr || '').trim();
  if (!value) return null;

  try {
    const parsed = new URL(value);
    if (!parsed.port) return null;
    const port = Number(parsed.port);
    return Number.isFinite(port) ? port : null;
  } catch {
    const match = value.match(DIGIT_SUFFIX);
    if (!match) return null;
    const port = Number(match[1]);
    return Number.isFinite(port) ? port : null;
  }
}

export function nextAvailablePort(usedPorts: number[], start: number): string {
  const used = new Set(usedPorts.filter((p) => Number.isFinite(p) && p > 0));
  let candidate = start;
  while (used.has(candidate)) candidate += 1;
  return String(candidate);
}

function preferredPortStart(base: number, nodeId: number): number {
  const raw = String(nodeId).trim();
  if (!raw) return base;

  const match = raw.match(DIGIT_SUFFIX);
  if (!match) return base;

  const suffix = Number(match[1]);
  if (!Number.isFinite(suffix) || suffix < 0) return base;
  return base + Math.max(0, suffix - 1);
}

interface DiskdbPortSource {
  rpc_endpoint?: string | null;
}

/**
 * Pick a dynamic diskdb crowdb-rpc port for a node: offset the base by the
 * node-id suffix, then increment past ports already assigned to other
 * diskdb instances (extracted from their `rpc_endpoint`) and any
 * extra remembered ports.
 */
export function diskdbPortDefaultsForNode(
  instances: DiskdbPortSource[],
  nodeId: number,
  rpcStart = DISKDB_RPC_PORT_BASE,
  extraUsedRpcPorts: number[] = [],
): string {
  const usedPorts = [...extraUsedRpcPorts, ...instances.map(instance => extractPort(instance.rpc_endpoint)).filter((port): port is number => port !== null)];
  return nextAvailablePort(usedPorts, preferredPortStart(rpcStart, nodeId));
}
