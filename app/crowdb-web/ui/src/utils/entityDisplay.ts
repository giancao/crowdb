// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

export type UiHealth = 'Healthy' | 'Degraded' | 'Failed' | 'Unknown';
export type UiRole = 'Leader' | 'Follower' | 'Remote' | 'Unknown';

function normalize(value?: string | null): string {
  return String(value || '').trim().toLowerCase();
}

function stripKnownPrefix(value: string, prefix: string): string {
  const raw = String(value || '').trim();
  if (!raw) return raw;
  const exact = `${prefix}-`;
  if (raw.toLowerCase().startsWith(exact.toLowerCase())) return raw.slice(exact.length);
  return raw;
}

function titleCaseToken(token: string): string {
  return token ? `${token[0].toUpperCase()}${token.slice(1)}` : '';
}

export function toDisplayState(value?: string | null): string {
  const raw = normalize(value);
  if (!raw) return 'Unknown';
  return raw.split('_').map(titleCaseToken).join(' ');
}

export function toUiHealth(value?: string | null): UiHealth {
  const raw = normalize(value);
  if (!raw) return 'Unknown';
  if (raw === 'up' || raw === 'healthy') return 'Healthy';
  if (raw === 'degraded') return 'Degraded';
  if (raw === 'down' || raw === 'failed' || raw === 'unhealthy' || raw === 'unavailable') return 'Failed';
  if (raw === 'running') return 'Healthy';
  if (raw === 'initializing' || raw === 'starting' || raw === 'unknown') return 'Unknown';
  if (raw === 'draining' || raw === 'stopped' || raw === 'damaged') return 'Failed';
  return 'Unknown';
}

// HwStatus enum values from common_type.proto:
// 0=Init, 1=Up, 2=Maintenance, 3=Suspect, 4=Missing, 5=Bad, 6=Offline
export function hwStatusToUiHealth(status: number): UiHealth {
  switch (status) {
    case 1: return 'Healthy';
    case 0: return 'Unknown';
    case 2: return 'Degraded';
    case 3: return 'Degraded';
    case 4: return 'Failed';
    case 5: return 'Failed';
    case 6: return 'Failed';
    default: return 'Unknown';
  }
}

export type HwStatusName = 'Init' | 'Up' | 'Maintenance' | 'Suspect' | 'Missing' | 'Bad' | 'Offline';

export const HW_STATUS_NAMES: HwStatusName[] = ['Init', 'Up', 'Maintenance', 'Suspect', 'Missing', 'Bad', 'Offline'];

export function hwStatusLabel(s: number): HwStatusName {
  if (s >= 0 && s <= 6) return HW_STATUS_NAMES[s];
  return 'Init';
}

export function hwStatusValue(label: HwStatusName): number {
  return HW_STATUS_NAMES.indexOf(label);
}

export function toUiRole(value?: string | null): UiRole {
  const raw = normalize(value);
  if (raw === 'leader') return 'Leader';
  if (raw === 'follower') return 'Follower';
  if (raw === 'remote') return 'Remote';
  return 'Unknown';
}

export function toUiReplicaRole(value?: string | null, state?: string | null): UiRole | undefined {
  const rawState = normalize(state);
  if (!rawState || rawState === 'unknown' || rawState === 'initializing') return undefined;
  const rawRole = normalize(value);
  if (rawRole === 'leader') return 'Leader';
  if (rawRole === 'follower') return 'Follower';
  return undefined;
}

/** A replica whose node found its journal damaged; it does not run or vote. */
export function isDamagedReplica(replica?: { state?: string | null } | null): boolean {
  return normalize(replica?.state) === 'damaged';
}

/** A replica that is joining its group: it catches up and does not vote yet. */
export function isCatchingUpReplica(replica?: { state?: string | null } | null): boolean {
  return normalize(replica?.state) === 'catching_up';
}

type ChangeLike = { state: string; kind: string; replica_id?: string | number | null; node_id: string | number; replaced_replica_id?: string | number; step: string; waiting?: string; error?: string };

/** Whether the membership change of the group is being carried out. */
export function changeInProgress(change?: { state: string } | null): boolean {
  return change?.state === 'submitted' || change?.state === 'running';
}

/** Whether the membership change of the group stopped: it goes on when it is tried again. */
export function changeStopped(change?: { state: string } | null): boolean {
  return change?.state === 'stopped';
}

/**
 * Whether the membership of the group is changing: its change is being
 * carried out or stopped, or the group's record names one that is begun
 * and not completed. No other change of the group starts meanwhile.
 */
export function membershipChanging(group?: { change?: { state: string } | null; membership_state?: string | null } | null): boolean {
  return changeInProgress(group?.change) || changeStopped(group?.change) || normalize(group?.membership_state) === 'installing';
}

/** What a membership change does: `Adding replica 4 on Node 2`. The replica that is added has no id until the change begins. */
export function changeTitle(change: ChangeLike): string {
  if (change.kind === 'replace_replica') {
    const replaced = `Replacing replica ${change.replaced_replica_id ?? '?'}`;
    return change.replica_id == null ? `${replaced} on Node ${change.node_id}` : `${replaced} with replica ${change.replica_id} on Node ${change.node_id}`;
  }
  if (change.kind === 'remove_replica') return `Removing replica ${change.replica_id ?? '?'}`;
  return change.replica_id == null ? `Adding a replica on Node ${change.node_id}` : `Adding replica ${change.replica_id} on Node ${change.node_id}`;
}

/**
 * The change line of a group: what its change does and waits for, or,
 * when Group 0 holds no operation for a change that is recorded as begun,
 * that an epoch is being installed. `undefined` when the membership does
 * not change, and for a change that stopped: that one shows why it stopped.
 */
export function membershipChangeLine(group?: { change?: ChangeLike | null; membership_state?: string | null; membership_epoch?: number | null } | null): string | undefined {
  if (group?.change && changeInProgress(group.change)) return changeLine(group.change);
  if (changeStopped(group?.change) || !membershipChanging(group)) return undefined;
  return group?.membership_epoch == null ? 'Installing a membership epoch' : `Installing membership epoch ${group.membership_epoch}`;
}

/** `Adding replica 4 on Node 2 · <what the step waits for>`: the change line of a group that changes. */
export function changeLine(change: ChangeLike): string {
  const step = change.state === 'submitted' ? 'submitted' : change.step.replace(/_/g, ' ');
  return `${changeTitle(change)} · ${change.waiting || step}`;
}

/**
 * The nodes that cannot take a new replica of the group: those that hold one
 * of its replicas, a replica that is still joining included. Such a node
 * becomes free when that replica is gone from the group. Only this group's
 * replicas count: what another group is doing does not take a node away.
 */
export function replicaNodesInUse(group: { replicas?: { node_id?: number | null }[] | null }): Set<number> {
  return new Set((group.replicas || []).map((replica) => replica.node_id || 0));
}

/** Shown under a replica action that is disabled while its group changes. */
export const MEMBERSHIP_CHANGE_HINT = 'Membership change in progress';

/** Shown when a damaged replica is deleted: what happens to it and to its journal. */
export function damagedReplicaDeleteWarning(replicaId: string | number): string {
  return `Replica ${replicaId} is removed from the group without adding a new one. The damaged journal is kept on the node, renamed.`;
}

/** A member whose node does not answer: nothing is known of its replica. */
export function isUnreachableReplica(replica?: { state?: string | null } | null): boolean {
  return normalize(replica?.state) === 'unknown';
}

/** Shown when a member whose node does not answer is deleted: it is taken out without its node. */
export function unreachableReplicaDeleteWarning(replicaId: string | number): string {
  return `The node of replica ${replicaId} does not answer. The replica is taken out of the group without its node: the data it holds stays there and is deleted when the node answers again. Replica id ${replicaId} is not used again.`;
}

export function isAvailableProcess(process?: { state?: string | null; health?: string | null } | null): boolean {
  return normalize(process?.state) === 'running' && normalize(process?.health) === 'up';
}

export function prefixedId(prefix: string, id: string | number): string {
  return `${prefix}-${stripKnownPrefix(String(id), prefix)}`;
}

export function rackLabel(id: string): string {
  return prefixedId('R', id);
}

export function nodeLabel(id: string): string {
  return prefixedId('N', id);
}

export function serverLabel(nodeId: string): string {
  return prefixedId('PKV', nodeId);
}

export function storeLabel(id: string | number): string {
  return prefixedId('S', id);
}

export function groupLabel(id: string | number): string {
  return prefixedId('G', id);
}

export function localReplicaLabel(id: string | number): string {
  return prefixedId('LR', id);
}

export function remoteReplicaLabel(id: string | number): string {
  return prefixedId('RR', id);
}
