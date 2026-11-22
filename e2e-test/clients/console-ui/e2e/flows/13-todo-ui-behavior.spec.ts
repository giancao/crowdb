// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
// Baseline: 0.93s (2026-10-12)

import { test, expect } from '../fixtures/realBackend';
import { apiContext, fixtureNode } from '../fixtures/localSetup';

test.describe('cluster · registry browser', () => {
  test('hash slot warning stays healthy and persists across reload', async ({ page, baseURL }) => {
    const api = await apiContext(baseURL!);
    try {
      const detail = 'CDB instance is outside the fixed hash slot plan; explicit hash slot migration is required';
      const steps = Object.fromEntries(['access-server', 'chunk-kv', 'chunkdb', 'diskdb', 'diskio', 'paxos-kv'].map(kind => [kind, kind === 'chunkdb' ? { state: 'warning', detail } : { state: 'disabled' }]));
      const saved = await api.put(`/api/nodes/${fixtureNode}/service-plan`, { data: { revision: 0, steps } });
      expect(saved.ok(), await saved.text()).toBeTruthy();
      await page.goto('/?domain=Cluster');
      const item = page.getByTestId(`tree-node-SERVICE-chunkdb-${fixtureNode}`);
      await expect(item.getByTitle('Healthy', { exact: true })).toBeVisible();
      await expect(item.getByRole('button', { name: `CDB-${fixtureNode}`, exact: true })).toHaveAttribute('title', `CDB-${fixtureNode} · ${detail}`);
      await page.reload();
      await expect(item.getByTitle('Healthy', { exact: true })).toBeVisible();
      expect((await (await api.get('/api/service-plans')).json())[String(fixtureNode)].steps.chunkdb.state).toBe('warning');
    } finally {
      await api.dispose();
    }
  });
});
