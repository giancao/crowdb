// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { expect, it, vi } from 'vitest';
import { storageLifecycleMenu } from './storage';
import type { MenuTarget } from '../topology/TopologyCanvas';

it('routes disks to the node storage workspace while retaining diagnostic actions', () => {
  const items = ['ddb-scan', 'disk-change-status', 'del-disk'].map(id => ({ id, label: id, onSelect: vi.fn() }));
  const target = { type: 'Disk', id: 'disk', parentIds: { node_id: 7 } } as MenuTarget;
  const open = vi.fn();
  expect(storageLifecycleMenu(items, { type: 'Node', id: '7' } as MenuTarget, open)).toBe(items);
  const routed = storageLifecycleMenu(items, target, open);
  expect(routed.map(item => item.id)).toEqual(['manage-node-storage', 'ddb-scan']);
  const entry = routed[0];
  if (!('separator' in entry)) { expect(entry.onSelect).toBeTypeOf('function'); entry.onSelect?.(); }
  expect(open).toHaveBeenCalledWith(7);
});
