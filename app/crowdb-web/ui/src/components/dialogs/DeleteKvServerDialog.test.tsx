// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { GroupHealth, type GroupView } from '../../types';
import { DeleteKvServerDialog } from './DeleteKvServerDialog';

afterEach(() => { vi.unstubAllGlobals(); });
const target = { store_id: 7, group_id: 70, replica_id: 3, remaining_members: 2 };
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });

it('disables deletion on refusal and sends only the preview request', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(json({ error: 'node holds a replica of Group 0' }, 409));
  vi.stubGlobal('fetch', fetch);
  render(<DeleteKvServerDialog groups={[]} nodeId={1} label="KV" onClose={vi.fn()} onDeleted={vi.fn()} />);
  expect(await screen.findByRole('alert')).toHaveTextContent('Group 0');
  expect(screen.getByRole('button', { name: 'Delete KV' })).toBeDisabled();
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(String(fetch.mock.calls[0][0])).toContain('/api/nodes/1/server/removal-preview');
});

it('lists members after removal and keeps pending groups visible until an explicit retry succeeds', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(json([target])).mockResolvedValueOnce(json({
    message: 'Delete again when the replica is removed', pending: [{ ...target,
      progress: { operation_id: 9, step: 'removing', waiting: 'waiting for node 4' } }],
  }, 202)).mockResolvedValueOnce(json([])).mockResolvedValueOnce(new Response(null, { status: 204 }));
  vi.stubGlobal('fetch', fetch);
  const done = vi.fn();
  render(<DeleteKvServerDialog groups={[]} nodeId={4} label="KV" onClose={vi.fn()} onDeleted={done} />);
  const rows = within(await screen.findByRole('table')).getAllByRole('row');
  expect(within(rows[1]).getAllByRole('cell').map(cell => cell.textContent)).toEqual(['7','70','3','2']);
  const confirm = screen.getByRole('button', { name: 'Delete KV' });
  fireEvent.click(confirm);
  expect(await screen.findByRole('listitem')).toHaveTextContent('Group 70 / Replica 3 · removing waiting for node 4');
  await screen.findByText('No replicas on this node.');
  expect(done).not.toHaveBeenCalled();
  fireEvent.click(confirm);
  await waitFor(() => expect(done).toHaveBeenCalledOnce());
  expect(fetch.mock.calls.filter(([, options]) => options.method === 'DELETE')).toHaveLength(2);
});

it('shows matching membership progress while deletion is waiting for Group 0', async () => {
  let finish!: (response: Response) => void;
  const deleting = new Promise<Response>(resolve => { finish = resolve; });
  vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(json([target])).mockReturnValueOnce(deleting));
  const props = { nodeId: 4, label: 'KV', onClose: vi.fn(), onDeleted: vi.fn() };
  const view = render(<DeleteKvServerDialog {...props} groups={[]} />);
  await screen.findByRole('table');
  fireEvent.click(screen.getByRole('button', { name: 'Delete KV' }));
  expect(await screen.findByRole('listitem')).toHaveTextContent('Awaiting observation');
  const group: GroupView = { store_id: '7', group_id: '70', state: GroupHealth.Healthy, replicas: [],
    change: { kind: 'remove_replica', state: 'running', id: 9, node_id: 4, replica_id: '3',
      step: 'removing', waiting: 'waiting for node 4', started_unix_ms: 1 } };
  view.rerender(<DeleteKvServerDialog {...props} groups={[group]} />);
  expect(screen.getByRole('listitem')).toHaveTextContent('removing waiting for node 4');
  finish(new Response(null, { status: 204 }));
  await waitFor(() => expect(props.onDeleted).toHaveBeenCalledOnce());
});
