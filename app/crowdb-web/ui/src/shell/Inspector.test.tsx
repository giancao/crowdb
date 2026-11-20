// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { DetailsTab } from './Inspector';
import { Domain, type EnrichedStoreView } from '../types';

const stores: EnrichedStoreView[] = [{
  store_id: '7',
  nodes: [10, 11],
  groups: [{
    store_id: '7',
    group_id: '70',
    state: 'degraded' as any,
    replicas: [
      { replica_id: '700', node_id: 10, store_id: '7', group_id: '70', role: 'leader' as any, state: 'running' as any, engine_healthy: true },
      { replica_id: '701', node_id: 11, store_id: '7', group_id: '70', role: 'unknown' as any, state: 'damaged' as any, engine_healthy: false,
        damage: { reason: 'segment 7 has invalid regions [40..133]', detected_unix_ms: 1700000000000 } },
    ],
  }],
}];

function properties(replicaId: string, shown: EnrichedStoreView[] = stores) {
  render(<DetailsTab entity={{ type: 'Replica', id: replicaId, domain: Domain.KV, parentIds: { store_id: '7', group_id: '70', node_id: '11' } }}
    nodes={[]} racks={[]} servers={[]} stores={shown} capacityUsage={null} hardwareCapacity={null} diskdbInstances={[]}
    selectEntity={vi.fn()} setDomain={vi.fn()} />);
  const value = (label: string) => screen.queryByText(label, { selector: 'dt' })?.nextElementSibling?.textContent;
  return { value };
}

function groupProperties(shown: EnrichedStoreView[]) {
  render(<DetailsTab entity={{ type: 'Group', id: '70', domain: Domain.KV, parentIds: { store_id: '7' } }}
    nodes={[]} racks={[]} servers={[]} stores={shown} capacityUsage={null} hardwareCapacity={null} diskdbInstances={[]}
    selectEntity={vi.fn()} setDomain={vi.fn()} />);
  return (label: string) => screen.queryByText(label, { selector: 'dt' })?.nextElementSibling?.textContent;
}

/** The group with a replica that is joining and the change that adds it. */
function changing(state: 'running' | 'stopped' | 'failed' | 'succeeded' | 'cancelled', extra: { waiting?: string; error?: string } = {}): EnrichedStoreView[] {
  const step = state === 'succeeded' ? 'done' : state === 'running' ? 'catching_up' : state === 'stopped' ? 'promoting' : 'failed';
  return [{
    ...stores[0],
    groups: [{
      ...stores[0].groups[0],
      replicas: [
        stores[0].groups[0].replicas[0],
        { replica_id: '702', node_id: 11, store_id: '7', group_id: '70', role: 'unknown' as any, state: 'catching_up' as any, engine_healthy: true,
          applied: 120, catch_up_target: 150 },
      ],
      membership_state: state === 'stopped' ? 'installing' : 'ready',
      change: { id: 3, state, kind: 'add_replica', replica_id: '702', node_id: 11, step, started_unix_ms: 1700000000000, ...extra },
    }],
  }];
}

describe('Properties of a replica', () => {
  it('shows the damage of a replica whose journal is damaged, and what to do about it', () => {
    const { value } = properties('701');
    expect(value('State')).toBe('Damaged');
    expect(value('Damage')).toBe('segment 7 has invalid regions [40..133]');
    expect(value('Detected')).toBe('2023-11-14T22:13:20.000Z');
    // A replica that does not run has no engine to report on.
    expect(value('Engine Healthy')).toBeUndefined();
    expect(screen.getByTestId('replica-damaged-hint')).toHaveTextContent(
      'This replica does not vote. Right-click it and choose "Replace Damaged Replica…" to restore the group\'s redundancy. The damaged journal is kept on the node, renamed.');
  });

  it('shows none of it for a running replica', () => {
    const { value } = properties('700');
    expect(value('State')).toBeUndefined();
    expect(value('Damage')).toBeUndefined();
    expect(value('Engine Healthy')).toBe('Yes');
    expect(screen.queryByTestId('replica-damaged-hint')).toBeNull();
  });
});

describe('Properties while the membership of a group changes', () => {
  it('shows what a replica that is joining has applied, and nothing of an engine or a role', () => {
    const { value } = properties('702', changing('running'));
    expect(value('State')).toBe('Catching up');
    expect(value('Applied')).toBe('120 / 150');
    expect(value('Engine Healthy')).toBeUndefined();
    expect(screen.queryByTestId('replica-damaged-hint')).toBeNull();
  });

  it('shows the change of the group with what it waits for', () => {
    const value = groupProperties(changing('running', { waiting: 'waiting for replica 702 to apply slot 150: applied 120' }));
    expect(value('Change')).toBe('Adding replica 702 on Node 11 · waiting for replica 702 to apply slot 150: applied 120');
    expect(value('Last change failed')).toBeUndefined();
  });

  it('shows why the last change failed until another one starts', () => {
    const value = groupProperties(changing('failed', { error: 'replica 702 made no progress for 10 s' }));
    expect(value('Last change failed')).toBe('replica 702 made no progress for 10 s');
    expect(value('Change')).toBeUndefined();
  });

  it('shows neither for a change that is done', () => {
    const value = groupProperties(changing('succeeded'));
    expect(value('Change')).toBeUndefined();
    expect(value('Last change failed')).toBeUndefined();
  });

  it('shows why a change stopped, not that it is in progress', () => {
    const value = groupProperties(changing('stopped', { error: 'node 11 refused the install: HTTP 409' }));
    expect(value('Change stopped')).toBe('node 11 refused the install: HTTP 409');
    expect(value('Change')).toBeUndefined();
    expect(value('Last change failed')).toBeUndefined();
  });

  it('shows what the last change was when it was cancelled', () => {
    const value = groupProperties(changing('cancelled'));
    expect(value('Last change cancelled')).toBe('Adding replica 702 on Node 11');
    expect(value('Change')).toBeUndefined();
    expect(value('Last change failed')).toBeUndefined();
  });

  it('shows a change this console does not run from the record of the group', () => {
    const recorded: EnrichedStoreView[] = [{
      ...stores[0],
      groups: [{ ...stores[0].groups[0], membership_state: 'installing', membership_epoch: 5 }],
    }];
    expect(groupProperties(recorded)('Change')).toBe('Installing membership epoch 5');
  });
});
