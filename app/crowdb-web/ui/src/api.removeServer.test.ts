// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import { afterEach, describe, expect, it, vi } from 'vitest';
import { removeServer } from './api';

describe('deleting the KV server of a node', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it('resolves when the server is deleted and rejects with what is pending while replicas are still being deleted', async () => {
    const fetch = vi.fn<[RequestInfo | URL, RequestInit?], Promise<Response>>();
    vi.stubGlobal('fetch', fetch);
    fetch.mockResolvedValueOnce(new Response(null, { status: 204 }));
    await expect(removeServer(4)).resolves.toBeUndefined();
    expect(String(fetch.mock.calls[0][0])).toContain('/api/nodes/4/server');
    expect(fetch.mock.calls[0][1]?.method).toBe('DELETE');

    const pending = { pending: [{ store_id: 7, group_id: 70, replica_id: 3 }], message: '1 of node 4\'s replicas are still being deleted' };
    fetch.mockResolvedValueOnce(new Response(JSON.stringify(pending), { status: 202, headers: { 'Content-Type': 'application/json' } }));
    await expect(removeServer(4)).rejects.toThrow("1 of node 4's replicas are still being deleted");

    fetch.mockResolvedValueOnce(new Response(JSON.stringify({ error: 'node 1 holds a replica of Group 0' }), { status: 409 }));
    await expect(removeServer(1)).rejects.toThrow('HTTP 409: node 1 holds a replica of Group 0');
  });
});
