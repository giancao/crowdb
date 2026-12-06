// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import type { APIRequestContext } from '@playwright/test';
import { expect } from './realBackend';

export type DeployedKind = 'diskdb' | 'diskio' | 'chunkdb' | 'chunk-kv' | 'access-server';
const listeners: Record<DeployedKind, Record<string, number>> = {
  diskdb: { rpc_port: 7100 },
  diskio: { rpc_port: 7200 },
  chunkdb: { http_port: 7300, rpc_port: 7301 },
  'chunk-kv': { http_port: 7400, rpc_port: 7401 },
  'access-server': { http_port: 9000, s3_port: 9001, health_port: 9002 },
};

/** Deploy the listed services on every node with one explicit request per service, kind by kind.
 * A storage consumer answers 409 `Waiting: …` until its prerequisites exist; that request is repeated until it is accepted. */
export async function deployServices(request: APIRequestContext, nodes: number[], kinds: DeployedKind[]) {
  for (const kind of kinds) {
    for (const node of nodes) {
      await expect.poll(async () => {
        const defaults = await request.get('/api/deployment-defaults');
        expect(defaults.ok(), await defaults.text()).toBe(true);
        const value = { ...(await defaults.json())[kind], ...listeners[kind] };
        const response = kind === 'diskdb'
          ? await request.post(`/api/nodes/${node}/diskdb/deploy`, { data: { rpc_port: value.rpc_port, ...(value.http_port === undefined ? {} : { http_port: value.http_port }) } })
          : await request.post(`/api/nodes/${node}/services/deploy`, { data: {
            kind, ...value,
            ...(kind === 'diskio' ? { disk_group_id: 0 } : {}),
            ...(kind === 'chunk-kv' ? { metadata_store_id: 0, bootstrap_group_id: 1 } : {}),
          } });
        if (response.status() === 201) return 'deployed';
        const body = await response.text();
        if (response.status() === 409 && body.includes('Waiting: ')) return body;
        throw new Error(`Node ${node}: ${kind} deployment was refused: ${response.status()} ${body}`);
      }, { timeout: 60_000, intervals: [500], message: `Node ${node}: ${kind} deploys` }).toBe('deployed');
    }
  }
}
