// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { describe, expect, it, vi } from 'vitest';
import { renderHook } from '@testing-library/react';
import { useClusterMenus } from './useClusterMenus';
import type { MenuContext } from './context';
import type { MenuItem, MenuItemOrSeparator } from '../components/ContextMenu';
import { Domain } from '../types';
import * as api from '../api';

vi.mock('../api', () => ({ removeReplica: vi.fn(), removeGroup: vi.fn(), cancelMembershipChange: vi.fn(), retryMembershipChange: vi.fn() }));

function menus(damagedReplicas: Set<string>, changingGroups = new Set<string>(), operations: { stopped?: Set<string>; cancellable?: Set<string>; unreachable?: Set<string>; voters?: string[] } = {}) {
  const setDialog = vi.fn();
  const requestDelete = vi.fn();
  const runMutation = vi.fn(async (_action: string, _target: string, operation: () => Promise<unknown>) => { await operation(); });
  const context = {
    managementAuthorized: true, domain: Domain.KV, physicalActive: false,
    modules: undefined, setDialog, requestDelete, runMutation,
    groups: [{ store_id: 1, group_id: 5, voting_replica_ids: operations.voters }],
    diskdbNodeIds: new Set<number>(), capacityUsage: null, damagedReplicas, changingGroups,
    stoppedGroups: operations.stopped, cancellableGroups: operations.cancellable, unreachableReplicas: operations.unreachable,
  } as unknown as MenuContext;
  const { result } = renderHook(() => useClusterMenus(context));
  const actions = (items: MenuItemOrSeparator[]) => items.filter((item): item is MenuItem => !('separator' in item));
  const replica = (id: string) => actions(result.current({ type: 'Replica', id, parentIds: { store_id: '1', group_id: '5', node_id: '7' } }));
  const group = (storeId: string, id: string) => actions(result.current({ type: 'Group', id, parentIds: { store_id: storeId } }));
  return { replica, group, setDialog, requestDelete, runMutation };
}

describe('replica and group membership menus', () => {
  it('offers the replacement only for a replica its node reports as damaged', () => {
    const { replica, setDialog } = menus(new Set(['1:5:2']));
    const damaged = replica('2');
    expect(damaged.map(item => item.label)).toEqual(['Replace Damaged Replica…', 'Delete Replica']);
    expect(damaged.every(item => !item.disabled && item.hint === undefined)).toBe(true);
    expect(replica('3').map(item => item.label)).toEqual(['Delete Replica']);

    // Choosing the replacement opens its confirmation; nothing else happens.
    void damaged[0].onSelect?.();
    expect(setDialog).toHaveBeenCalledTimes(1);
    const update = setDialog.mock.calls[0][0] as (state: object) => object;
    expect(update({})).toEqual({ replaceReplica: { storeId: '1', groupId: '5', replicaId: '2', nodeId: '7' } });
  });

  it.each([[['1', '2', '3'], '2 voters'], [['1', '2'], '1 voter']])(
    'reports remaining voters and tolerance in the existing confirmation', (ids, expected) => {
      const { replica, requestDelete } = menus(new Set(), new Set(), { voters: ids as string[], unreachable: new Set(['1:5:2']) });
      void replica('2')[0].onSelect?.();
      expect(requestDelete.mock.calls[0][3]).toContain('without its node');
      expect(requestDelete.mock.calls[0][3]).toContain(`After removal: ${expected} remaining. Tolerated voter failures: 0.`);
      void replica('9')[0].onSelect?.();
      expect(requestDelete.mock.calls[1]).toHaveLength(3);
    },
  );
  it('warns in the delete confirmation of a damaged replica that it is not replaced', () => {
    const { replica, requestDelete } = menus(new Set(['1:5:2']));
    void replica('2')[1].onSelect?.();
    expect(requestDelete).toHaveBeenLastCalledWith('Replica', '2', expect.any(Function),
      'Replica 2 is removed from the group without adding a new one. The damaged journal is kept on the node, renamed.');
    // A replica that runs gets the plain confirmation.
    void replica('3')[0].onSelect?.();
    expect(requestDelete.mock.calls[1]).toHaveLength(3);
    expect(requestDelete.mock.calls[1].slice(0, 2)).toEqual(['Replica', '3']);
  });

  it('disables the three membership actions of a group while the console changes it and says why under their labels', () => {
    const { replica, group } = menus(new Set(['1:5:2']), new Set(['1:5']));
    const damaged = replica('2');
    expect(damaged.map(item => item.label)).toEqual(['Replace Damaged Replica…', 'Delete Replica']);
    expect(damaged.every(item => item.disabled)).toBe(true);
    expect(damaged.map(item => item.hint)).toEqual(['Membership change in progress', 'Membership change in progress']);
    // Every replica of the group is held back, not only the one the change is about.
    expect(replica('3').map(item => [item.label, item.disabled, item.hint])).toEqual([['Delete Replica', true, 'Membership change in progress']]);
    const add = (storeId: string, id: string) => group(storeId, id).find(item => item.label === 'Add Replica');
    expect(add('1', '5')).toMatchObject({ disabled: true, hint: 'Membership change in progress' });
    // Deleting the group is not a membership change of it.
    expect(group('1', '5').find(item => item.label === 'Delete Group')?.disabled).toBeFalsy();
    // Another group is not held back.
    expect(add('1', '6')).toMatchObject({ disabled: false, hint: undefined });
  });

  it('offers to try a stopped operation again and to cancel one that is carried out, and neither otherwise', async () => {
    const labels = (items: MenuItem[]) => items.map(item => item.label);
    // No operation in progress: the menu of the group is as it was.
    expect(labels(menus(new Set()).group('1', '5'))).toEqual(['Add Replica', 'Delete Group']);

    const stopped = menus(new Set(), new Set(['1:5']), { stopped: new Set(['1:5']) });
    expect(labels(stopped.group('1', '5'))).toEqual(['Add Replica', 'Retry Membership Change', 'Delete Group']);
    // Another group is not offered it.
    expect(labels(stopped.group('1', '6'))).toEqual(['Add Replica', 'Delete Group']);
    const retry = stopped.group('1', '5')[1];
    expect(retry.disabled).toBeFalsy();
    await retry.onSelect?.();
    expect(stopped.runMutation).toHaveBeenCalledWith('Retry Membership Change', '1/5', expect.any(Function), 'Membership change submitted again');
    expect(api.retryMembershipChange).toHaveBeenCalledWith('1', '5');

    const running = menus(new Set(), new Set(['1:5']), { cancellable: new Set(['1:5']) });
    expect(labels(running.group('1', '5'))).toEqual(['Add Replica', 'Cancel Membership Change', 'Delete Group']);
    await running.group('1', '5')[1].onSelect?.();
    expect(running.runMutation).toHaveBeenCalledWith('Cancel Membership Change', '1/5', expect.any(Function), 'Cancellation requested');
    expect(api.cancelMembershipChange).toHaveBeenCalledWith('1', '5');
  });

  it('takes a member whose node does not answer out without its node, also while the group changes', async () => {
    // The group changes and waits for the node of replica 4: deleting that replica is the way out.
    const { replica, requestDelete, runMutation } = menus(new Set(), new Set(['1:5']), { unreachable: new Set(['1:5:4']) });
    expect(replica('4').map(item => [item.label, item.disabled, item.hint])).toEqual([['Delete Replica', false, undefined]]);
    // The other members of the group are held back as before.
    expect(replica('3').map(item => [item.label, item.disabled, item.hint])).toEqual([['Delete Replica', true, 'Membership change in progress']]);

    void replica('4')[0].onSelect?.();
    expect(requestDelete).toHaveBeenLastCalledWith('Replica', '4', expect.any(Function),
      'The node of replica 4 does not answer. The replica is taken out of the group without its node: the data it holds stays there and is deleted when the node answers again. Replica id 4 is not used again.');
    await (requestDelete.mock.calls[0][2] as () => Promise<void>)();
    expect(runMutation).toHaveBeenCalledWith('Delete Replica', '1/5/4', expect.any(Function));
    expect(api.removeReplica).toHaveBeenLastCalledWith('1', '5', '4', { unreachable: true });

    // A member whose node answers is deleted as before: its node is asked.
    const answering = menus(new Set());
    void answering.replica('3')[0].onSelect?.();
    await (answering.requestDelete.mock.calls[0][2] as () => Promise<void>)();
    expect(api.removeReplica).toHaveBeenLastCalledWith('1', '5', '3', undefined);
  });

  it('leaves the deletion of a replica available in a group the console is not changing', () => {
    // A replica left catching up by a console that went away is deleted this way.
    const { replica, group } = menus(new Set());
    expect(replica('4').map(item => [item.label, item.disabled, item.hint])).toEqual([['Delete Replica', false, undefined]]);
    expect(group('1', '5').find(item => item.label === 'Add Replica')).toMatchObject({ disabled: false, hint: undefined });
  });
});
