// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { ChunkBrowser } from './ChunkBrowser';
import { DomainProvider } from '../contexts/DomainContext';
import { SelectionProvider } from '../contexts/SelectionContext';
import { Domain, GroupHealth, ReplicaRole, ReplicaState, type EnrichedStoreView, type Node } from '../types';
import type { ServerSummary } from '../api';

vi.mock('./ownership/OwnershipPanel', () => ({ OwnershipPanel: () => <section aria-label="Chunk ownership" /> }));
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

const nodes: Node[] = [{ id: 1, rack_id: 1, host: 'localhost', ssh: { type: 'KeyDefault', user: 'test' } }];
const stores: EnrichedStoreView[] = [{ store_id: '0', nodes: [1], groups: ['1', '2'].map(group_id => ({
  store_id: '0', group_id, state: GroupHealth.Healthy,
  replicas: [{ replica_id: group_id, node_id: 1, store_id: '0', group_id: String(group_id),
    role: ReplicaRole.Leader, state: ReplicaState.Running, engine_healthy: true }],
})) }];
const item = (id: string) => ({ chunk_id: id, key_hex: id, chunk_type: 1, state: 1, strip_count: 0 });
const json = (value: unknown) => new Response(JSON.stringify(value), { headers: { 'Content-Type': 'application/json' } });
function browser(topology = stores, servers: ServerSummary[] = []) {
  return <DomainProvider initialDomain={Domain.Chunk}><SelectionProvider>
    <ChunkBrowser active onPlacement={() => {}} racks={[{ id: 1, nodes }]} nodes={nodes} servers={servers} stores={topology} />
  </SelectionProvider></DomainProvider>;
}

it('shows ownership only when a ChunkDB or an ordinary group can own hash slots', () => {
  vi.stubGlobal('fetch', vi.fn(async () => json({ chunks: [], scanned: 0, next: null, owners: 0, failures: [], observed_at_ms: 0 })));
  const group0: EnrichedStoreView[] = [{ ...stores[0], groups: [{ ...stores[0].groups[0], group_id: '0' }] }];
  const { rerender } = render(browser(group0));
  expect(screen.queryByRole('region', { name: 'Chunk ownership' })).toBeNull();
  rerender(browser(group0, [{ id: 'chunkdb-1', node_id: 1, pid: 7, start_pending: false, health: 'up', service_type: 'chunkdb' }]));
  expect(screen.getByRole('region', { name: 'Chunk ownership' })).toBeVisible();
  rerender(browser(stores));
  expect(screen.getByRole('region', { name: 'Chunk ownership' })).toBeVisible();
});

it('finishes Node pagination through an unchanged topology refresh and skips exhausted groups', async () => {
  let finishPage!: (response: Response) => void;
  let pendingSignal: AbortSignal | undefined;
  const fetchMock = vi.fn(async (url: string, options?: RequestInit) => {
    const request = new URL(url, 'http://localhost');
    if (request.pathname === '/api/chunks') return json({ chunks: [], scanned: 0, next: null, owners: 0, failures: [], observed_at_ms: 0 });
    if (request.pathname.includes('/groups/2/')) return json({ items: [item('other-group')] });
    if (request.searchParams.has('start_after')) {
      pendingSignal = options?.signal as AbortSignal;
      return new Promise<Response>(resolve => { finishPage = resolve; });
    }
    return json({ items: [item('first-page')], next_start_after: 'cursor-1' });
  });
  vi.stubGlobal('fetch', fetchMock);
  const { rerender } = render(browser());
  fireEvent.click(screen.getByRole('button', { name: 'N-1' }));
  const rows = within(screen.getByRole('table', { name: 'Pxgroup chunks' }));
  await rows.findByRole('button', { name: 'first-page' });
  expect(rows.getByRole('button', { name: 'other-group' })).toBeVisible();
  const pages = within(screen.getByRole('navigation', { name: 'Pxgroup chunk pages' }));
  fireEvent.click(pages.getByRole('button', { name: 'Next' }));
  rerender(browser(structuredClone(stores)));
  expect(pendingSignal?.aborted).toBe(false);
  await act(async () => { finishPage(json({ items: [item('second-page')] })); });
  expect(rows.getByRole('button', { name: 'second-page' })).toBeVisible();
  expect(rows.queryByRole('button', { name: 'other-group' })).toBeNull();
  expect(pages.getByRole('button', { name: 'Next' })).toBeDisabled();
  expect(fetchMock.mock.calls.filter(([url]) => url.includes('/groups/2/'))).toHaveLength(1);
  fireEvent.click(pages.getByRole('button', { name: 'Previous' }));
  await rows.findByRole('button', { name: 'first-page' });
  expect(rows.getByRole('button', { name: 'other-group' })).toBeVisible();
});

it('lists and filters every protocol chunk type (1–10)', async () => {
  const chunk = (id: string, chunk_type: number) => ({
    id_hex: id, chunk_type, state: 2, modify_ts: 1, capacity: 1024, sealed_length: 1024,
    strips: [], acknowledged_cursor: 0, writer_epoch: 0,
  });
  const fetchMock = vi.fn(async (url: string) => {
    const request = new URL(url, 'http://localhost');
    if (request.pathname === '/api/chunks') {
      const kind = Number(request.searchParams.get('chunk_type') ?? '0');
      const chunks = kind === 10
        ? [chunk('0a'.repeat(16), 10)]
        : [chunk('07'.repeat(16), 7), chunk('0a'.repeat(16), 10)];
      return json({ chunks, scanned: chunks.length, next: null, owners: 1, failures: [], observed_at_ms: 0 });
    }
    if (request.pathname.includes('/groups/2/')) return json({ items: [] });
    return json({ items: [{ chunk_id: '08'.repeat(16), key_hex: '08'.repeat(16), chunk_type: 8, state: 2, strip_count: 1 }] });
  });
  vi.stubGlobal('fetch', fetchMock);
  render(browser());
  const selector = screen.getByRole('combobox', { name: 'Chunk type' });
  const options = within(selector).getAllByRole('option').map(option => (option as HTMLOptionElement).value);
  expect(options).toEqual(['', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10']);
  const table = within(screen.getByRole('table', { name: 'Chunks' }));
  await table.findByText('Iceberg dedicated');
  expect(table.getByText('Dataset shared')).toBeVisible();

  fireEvent.change(selector, { target: { value: '10' } });
  await table.findByRole('button', { name: '0a'.repeat(16) });
  expect(fetchMock.mock.calls.some(([url]) => String(url).includes('/api/chunks?') && String(url).includes('chunk_type=10'))).toBe(true);

  fireEvent.click(screen.getByRole('button', { name: 'N-1' }));
  fireEvent.change(selector, { target: { value: '8' } });
  const pxTable = within(screen.getByRole('table', { name: 'Pxgroup chunks' }));
  await pxTable.findByText('Iceberg shared');
  expect(fetchMock.mock.calls.some(([url]) => String(url).includes('/groups/1/chunks?') && String(url).includes('chunk_type=8'))).toBe(true);
});
