// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
// Baseline: empty 0.92s, datacenter 1.3s, ownership 1.3s, Access plan 2.1s (2026-10-12)

import { test, expect } from '../fixtures/realBackend';
import { apiContext, createRack } from '../fixtures/registrySetup';
import { fixtureNode, fixtureRack } from '../fixtures/localSetup';
import { step } from '../fixtures/stepTimer';

test.describe('cluster · registry browser', () => {
  // The node is started and no cluster has admitted it.
  test('renders the SPA shell against a real empty backend', async ({ page }) => {
    const consoleErrors: string[] = [];
    page.on('console', (message) => {
      if (message.type() === 'error') {
        consoleErrors.push(message.text());
      }
    });

    await step('shell: goto', () => page.goto('/'));

    await expect(page.getByTestId('domain-cluster')).toBeVisible({ timeout: 3_000 });
    await expect(page.getByTestId('domain-kv')).toBeVisible({ timeout: 3_000 });

    const healthText = page.locator('header').getByText(/healthy|degraded|failed|unknown/i);
    await expect(healthText).toHaveText(/Unknown/);

    // Ignore transient network 404s; fail only on real JS/runtime errors.
    const jsErrors = consoleErrors.filter((e) => !/Failed to load resource/i.test(e));
    expect(jsErrors, jsErrors.join('\n')).toEqual([]);
  });

  // Baseline: reference three-node OCI 7.2s (2026-10-22).
  // Before Group 0 exists the racks are the draft the Web saves.
  test('datacenter root wraps racks; Add Rack from datacenter context menu', async ({ page, baseURL }) => {
    await step('dc-root: createRack 60', () => createRack(baseURL!, { id: 60, name: 'Rack Sixty' }));

    await step('dc-root: goto', () => page.goto('/'));
    await step('dc-root: add rack from DC UI', async () => {
      await page.getByTestId('domain-cluster').click();
      const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });

      // The datacenter root is the top treeitem, above the rack.
      const dcItem = aside.getByRole('treeitem').filter({ hasText: /^datacenter$/ });
      await expect(dcItem).toBeVisible({ timeout: 3_000 });
      await expect(aside.getByRole('treeitem').first()).toHaveText(/datacenter/);

      // The rack appears as the datacenter's child.
      await expect(aside.getByText('R-60 (Rack Sixty)')).toBeVisible({ timeout: 3_000 });

      await step('dc-root: diagram refresh', async () => {
            // The topology canvas also renders the datacenter node at layer 0.
        await expect(page.locator('.react-flow__node').filter({ hasText: 'datacenter' })).toBeVisible({ timeout: 3_000 });
      });

      // Right-click the datacenter → Add Rack (the only menu item).
      await step('dc-root: open rack editor', async () => {
        await aside.getByText('datacenter', { exact: true }).click({ button: 'right' });
        await page.getByRole('menuitem', { name: /add rack/i }).click();
      });

      await expect(page.getByRole('dialog', { name: 'Add Rack' })).toBeVisible();
      await page.getByLabel('Rack ID').fill('61');
      await page.getByLabel('Name (optional)').fill('Rack Sixty-One');
      await step('dc-root: mutation response', async () => {
        const created = page.waitForResponse(response => response.request().method() === 'POST'
          && new URL(response.url()).pathname === '/api/racks', { timeout: 3000 });
        await page.getByRole('button', { name: /create rack/i }).click();
        expect((await created).status()).toBe(201);
      });
      await step('dc-root: DOM refresh', async () => {
        // The new rack appears as another child of the datacenter.
        await expect(aside.getByText('R-61 (Rack Sixty-One)')).toBeVisible({ timeout: 3_000 });
      });
    });

    const api = await apiContext(baseURL!);
    try {
      await step('dc-root: verify rack API', async () => {
        const response = await api.get('/api/racks');
        expect(response.ok(), await response.text()).toBeTruthy();
        const racks = await response.json();
        expect(racks).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ id: 61, name: 'Rack Sixty-One' }),
          ]),
        );
      });
    } finally {
      await api.dispose();
    }
  });

  // The fixture admits its node and forms no Group 0.
  test('keeps Cluster and unprovisioned Chunk selections free of ownership probes', async ({ page }) => {
    const probes: string[] = [];
    page.on('request', request => { if (request.url().includes('/api/chunk-hash-slots')) probes.push(request.url()); });
    await page.goto('/');
    const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
    for (const name of ['datacenter', fixtureRack, `N-${fixtureNode}`]) {
      await aside.getByText(name, { exact: true }).click();
      await expect(page.getByRole('region', { name: 'Chunk ownership', exact: true })).toHaveCount(0);
    }
    await page.getByTestId('domain-chunk').click();
    const tree = page.getByRole('navigation', { name: 'Chunk hierarchy' });
    await tree.getByText(`N-${fixtureNode}`, { exact: true }).click();
    await expect(page.getByRole('region', { name: 'Chunk ownership', exact: true })).toHaveCount(0);
    expect(probes).toEqual([]);
    // The node's KV starts when Group 0 forms; until then nothing has failed.
    const node = await (await page.request.get(`/api/nodes/${fixtureNode}`)).json();
    expect(node.kv_server).toMatchObject({ health: 'unknown', state: 'unknown' });
    await expect(page.locator('header').getByTitle('Cluster health: Unknown', { exact: true })).toBeVisible();
  });

  // Baseline: 2.036s (2026-10-12), with the manual Add Node dialog that no longer exists.
  test('rejects a duplicate rack ID from the add dialog', async ({ page, baseURL }) => {
    await step('dup-id: createRack 37', () => createRack(baseURL!, { id: 37, name: 'r37' }));

    await step('dup-id: dup rack UI', async () => {
      await page.goto('/');
      await page.getByTestId('domain-cluster').click();
      const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });

      await aside.getByRole('button', { name: 'datacenter', exact: true }).click({ button: 'right' });
      await page.getByRole('menuitem', { name: 'Add Rack', exact: true }).click();
      const dialog = page.getByRole('dialog', { name: 'Add Rack' });
      await expect(dialog).toBeVisible();
      await dialog.getByLabel('Rack ID').fill('37');
      await dialog.getByLabel('Name (optional)').fill('duplicate');

      const responsePromise = page.waitForResponse(r => r.request().method() === 'POST' && new URL(r.url()).pathname === '/api/racks');
      await dialog.getByRole('button', { name: /create rack/i }).click();
      const response = await responsePromise;
      expect(response.status()).toBe(409);
    });

    const api = await apiContext(baseURL!);
    try {
      const racks = await (await api.get('/api/racks')).json();
      expect(racks.filter((rack: { id: number }) => rack.id === 37)).toEqual([expect.objectContaining({ name: 'r37' })]);
    } finally {
      await api.dispose();
    }
  });

});
