// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { describe, expect, it } from 'vitest';
import { changeInProgress, changeLine, changeStopped, changeTitle, isUnreachableReplica, damagedReplicaDeleteWarning, isCatchingUpReplica, isDamagedReplica, membershipChangeLine, membershipChanging, replicaNodesInUse, toUiHealth } from './entityDisplay';

describe('a replica with a damaged journal', () => {
  it('is told from every other state and shown as failed', () => {
    expect(isDamagedReplica({ state: 'damaged' })).toBe(true);
    expect(isDamagedReplica({ state: 'Damaged' })).toBe(true);
    for (const state of ['running', 'unknown', 'failed', '', undefined]) expect(isDamagedReplica({ state })).toBe(false);
    expect(isDamagedReplica(undefined)).toBe(false);
    expect(toUiHealth('damaged')).toBe('Failed');
  });

  it('says what deleting it does to the group and to its journal', () => {
    expect(damagedReplicaDeleteWarning(2))
      .toBe('Replica 2 is removed from the group without adding a new one. The damaged journal is kept on the node, renamed.');
  });
});

describe('a replica that is joining its group', () => {
  it('is told from every other state', () => {
    expect(isCatchingUpReplica({ state: 'catching_up' })).toBe(true);
    for (const state of ['running', 'damaged', 'unknown', '', undefined]) expect(isCatchingUpReplica({ state })).toBe(false);
    expect(isCatchingUpReplica(undefined)).toBe(false);
  });

  it('keeps its node from another replica of the same group, whatever the group records', () => {
    const replicas = [{ node_id: 1, state: 'running' }, { node_id: 2, state: 'catching_up' }];
    expect([...replicaNodesInUse({ replicas })]).toEqual([1, 2]);
    // A change that is recorded and not completed does not free the node either.
    expect([...replicaNodesInUse({ membership_state: 'installing', replicas } as Parameters<typeof replicaNodesInUse>[0])]).toEqual([1, 2]);
    expect([...replicaNodesInUse({})]).toEqual([]);
  });

  it('does not take its node away from another group', () => {
    const joining = { replicas: [{ node_id: 1, state: 'running' }, { node_id: 2, state: 'catching_up' }] };
    const other = { replicas: [{ node_id: 1, state: 'running' }] };
    expect(replicaNodesInUse(joining).has(2)).toBe(true);
    expect(replicaNodesInUse(other).has(2)).toBe(false);
  });
});

describe('a member whose node does not answer', () => {
  it('is the one nothing is known of', () => {
    expect(isUnreachableReplica({ state: 'unknown' })).toBe(true);
    for (const state of ['running', 'damaged', 'catching_up']) expect(isUnreachableReplica({ state })).toBe(false);
    expect(isUnreachableReplica(undefined)).toBe(false);
  });
});

describe('the membership change of a group', () => {
  const adding = { state: 'running', kind: 'add_replica', replica_id: 4, node_id: 2, step: 'catching_up', waiting: 'waiting for replica 4 to apply slot 150: applied 120' };

  it('is in progress while it is submitted or carried out', () => {
    for (const state of ['submitted', 'running']) expect(changeInProgress({ state })).toBe(true);
    for (const state of ['stopped', 'succeeded', 'failed', 'cancelled']) expect(changeInProgress({ state })).toBe(false);
    expect(changeInProgress(undefined)).toBe(false);
    expect(changeStopped({ state: 'stopped' })).toBe(true);
    expect(changeStopped({ state: 'running' })).toBe(false);
    expect(changeStopped(undefined)).toBe(false);
  });

  it('is named by what it does and followed by what it waits for', () => {
    expect(changeTitle(adding)).toBe('Adding replica 4 on Node 2');
    expect(changeLine(adding)).toBe('Adding replica 4 on Node 2 · waiting for replica 4 to apply slot 150: applied 120');
    // Before the first report the step stands in for the sentence.
    expect(changeLine({ ...adding, waiting: '' })).toBe('Adding replica 4 on Node 2 · catching up');
    expect(changeTitle({ state: 'running', kind: 'replace_replica', replica_id: 4, node_id: 2, replaced_replica_id: 3, step: 'removing' }))
      .toBe('Replacing replica 3 with replica 4 on Node 2');
    expect(changeTitle({ state: 'running', kind: 'remove_replica', replica_id: 3, node_id: 2, step: 'removing' })).toBe('Removing replica 3');
  });

  it('names no replica before the id of the one it adds is taken', () => {
    // Group 0 holds the operation; its leader has not begun it.
    const submitted = { state: 'submitted', kind: 'add_replica', node_id: 2, step: 'preparing' };
    expect(changeTitle(submitted)).toBe('Adding a replica on Node 2');
    expect(changeLine(submitted)).toBe('Adding a replica on Node 2 · submitted');
    expect(changeTitle({ state: 'submitted', kind: 'replace_replica', node_id: 2, replaced_replica_id: 3, step: 'preparing' }))
      .toBe('Replacing replica 3 on Node 2');
  });

  it('holds the group while its record names a change that is not completed, whoever runs it', () => {
    // Group 0 holds no operation for the change, or its record was not read.
    const recorded = { membership_state: 'installing', membership_epoch: 5 };
    expect(membershipChanging(recorded)).toBe(true);
    expect(membershipChangeLine(recorded)).toBe('Installing membership epoch 5');
    expect(membershipChangeLine({ membership_state: 'installing' })).toBe('Installing a membership epoch');
    // The operation says more.
    expect(membershipChanging({ change: adding, membership_state: 'ready' })).toBe(true);
    expect(membershipChangeLine({ ...recorded, change: adding })).toBe(changeLine(adding));
    // A change that ended does not hold the group; the record may still be read as installing once.
    expect(membershipChanging({ change: { ...adding, state: 'failed' }, membership_state: 'ready' })).toBe(false);
    expect(membershipChanging({ change: { ...adding, state: 'cancelled' }, membership_state: 'ready' })).toBe(false);
    expect(membershipChangeLine({ change: { ...adding, state: 'succeeded', step: 'done' }, membership_state: 'ready' })).toBeUndefined();
    expect(membershipChanging({ membership_state: 'ready' })).toBe(false);
    expect(membershipChanging(undefined)).toBe(false);
  });

  it('holds the group while its change is stopped, and shows no line of progress for it', () => {
    const stopped = { change: { ...adding, state: 'stopped', step: 'promoting', error: 'node 2 refused the install' }, membership_state: 'installing', membership_epoch: 5 };
    expect(membershipChanging(stopped)).toBe(true);
    expect(membershipChangeLine(stopped)).toBeUndefined();
  });
});
