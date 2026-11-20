// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { ReplaceReplicaDialog } from './ReplaceReplicaDialog';

afterEach(() => { vi.unstubAllGlobals(); });

function open(runMutation = vi.fn(async (_action: string, _target: string, operation: () => Promise<unknown>, _started?: string) => { await operation(); })) {
  const fetchMock = vi.fn(async () => new Response(JSON.stringify({ replica_id: 4, node_id: 7 }), { status: 202, headers: { 'content-type': 'application/json' } }));
  vi.stubGlobal('fetch', fetchMock);
  const onClose = vi.fn();
  const view = render(<ReplaceReplicaDialog isOpen onClose={onClose} storeId="1" groupId="5" replicaId="2" nodeId="7" runMutation={runMutation} />);
  return { fetchMock, onClose, runMutation, view };
}

describe('Replace Damaged Replica dialog', () => {
  it('names the replica, both steps and the kept journal, and sends nothing before it is confirmed', () => {
    const { fetchMock, runMutation } = open();
    expect(screen.getByRole('heading', { name: 'Replace damaged replica 2?' })).toBeVisible();
    expect(screen.getByText('Replica 2 is removed from the group.')).toBeVisible();
    expect(screen.getByText('A new replica with a new id is added on Node 7. It votes after it has caught up.')).toBeVisible();
    expect(screen.getByRole('status')).toHaveTextContent('The damaged journal is kept on the node, renamed.');
    expect(screen.getByRole('status')).toHaveTextContent('use Add Replica on Node 7 to finish');
    expect(fetchMock).not.toHaveBeenCalled();
    expect(runMutation).not.toHaveBeenCalled();
  });

  it('leaves the group untouched when it is cancelled', () => {
    const { fetchMock, onClose } = open();
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('asks for the replacement once when it is confirmed, reports it as started and closes', async () => {
    const { fetchMock, onClose, runMutation } = open();
    fireEvent.click(screen.getByRole('button', { name: 'Replace Replica' }));
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
    // The request returns when the replacement has started: that is what is reported.
    expect(runMutation).toHaveBeenCalledWith('Replace Damaged Replica', '1/5/2', expect.any(Function), 'Replacement started');
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe('/api/stores/1/groups/5/replicas/2/replace');
    expect(init.method).toBe('POST');
  });

  it('does not close a later dialog when the request returns after it was dismissed', async () => {
    let finish!: () => void;
    const pending = new Promise<void>(resolve => { finish = resolve; });
    const { onClose, runMutation, view } = open(vi.fn(async (_action: string, _target: string, _operation: () => Promise<unknown>, _started?: string) => pending));
    fireEvent.click(screen.getByRole('button', { name: 'Replace Replica' }));
    expect(runMutation).toHaveBeenCalledTimes(1);
    view.unmount();
    finish();
    await pending;
    expect(onClose).not.toHaveBeenCalled();
  });
});
