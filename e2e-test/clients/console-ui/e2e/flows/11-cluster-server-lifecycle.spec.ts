// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { test, expect } from '../fixtures/realBackend';
import { step } from '../fixtures/stepTimer';
import { nativeProcessAlive } from '../fixtures/nativeProcess';
import { accessDependencyReady, cycleAuxiliaryService, nativeServerInventory } from '../fixtures/nativeServiceLifecycle';

// Baseline: 9.7s (2026-11-01), original combined 3s assertions on the independent-observation image.
// Previous: 20.7s (2026-10-29), including external stop/start observation without Refresh.
test('native diagnostics: auxiliary menus stop and restart the actual typed process', async ({ page, request }) => {
  const alive = (pid: number) => nativeProcessAlive(0, pid);
  const list = () => nativeServerInventory(request);
  await page.goto('/?domain=Cluster');
  await expect(page.locator('header').getByTitle('Cluster health: Healthy', { exact: true })).toBeVisible();
  for (const [kind, label, prefix] of [['chunkdb', 'crowdb-chunk-db', 'CDB'], ['diskio', 'crowdb-disk-io', 'DIO'], ['chunk-kv', 'crowdb-chunk-kv', 'CKV'], ['access-server', 'crowdb-access-server', 'AS']]) {
    await cycleAuxiliaryService(page, request, kind, label, prefix);
  }
  await step('native lifecycle: observe external service changes without browser refresh', async () => {
    const access = (await list()).find((row: { node_id: number; service_type: string }) => row.node_id === 1 && row.service_type === 'access-server');
    const stopped = await request.post(`/api/services/${access.id}/stop`, { data: {} });
    expect(stopped.ok(), await stopped.text()).toBe(true);
    await expect.poll(() => alive(access.pid), { intervals: [100] }).toBe(false);
    await expect(page.locator('header').getByTitle('Cluster health: Failed', { exact: true })).toBeVisible();
    await accessDependencyReady(request, access.node_id);
    const started = await request.post(`/api/services/${access.id}/restart`, { data: {} });
    expect(started.ok(), await started.text()).toBe(true);
    await expect(page.locator('header').getByTitle('Cluster health: Healthy', { exact: true })).toBeVisible();
  });
  expect(await list()).toHaveLength(18);
});

// Baseline: new native defaults/reopen acceptance (2026-10-04).
// Baseline: 5.6s (2026-10-16), before adding Dataset listener.
// Baseline: 5.9s (2026-10-27), before separating live health from registration equality.
test('native diagnostics: auxiliary dialogs reopen with unused IDs ports and valid dependencies', async ({ page, request }) => {
  const response = await request.get('/api/deployment-defaults?node_id=1');
  expect(response.ok(), await response.text()).toBe(true);
  const defaults = await response.json();
  const serversResponse = await request.get('/api/servers');
  expect(serversResponse.ok()).toBe(true);
  const servers = await serversResponse.json();
  const mutations: string[] = [];
  page.on('request', current => {
    const path = new URL(current.url()).pathname;
    if (path.startsWith('/api/') && !['GET', 'HEAD', 'OPTIONS'].includes(current.method())) mutations.push(`${current.method()} ${path}`);
  });
  await page.goto('/?domain=Cluster');
  const sidebar = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
  for (const [kind, label] of [['chunkdb', 'crowdb-chunk-db'], ['diskio', 'crowdb-disk-io'], ['chunk-kv', 'crowdb-chunk-kv'], ['access-server', 'crowdb-access-server']]) {
    for (let reopen = 0; reopen < 2; reopen++) {
      await sidebar.getByRole('button', { name: 'N-1', exact: true }).click({ button: 'right' });
      await page.getByRole('menuitem', { name: `Deploy ${label}`, exact: true }).click();
      const dialog = page.getByRole('dialog', { name: `Deploy ${label}`, exact: true });
      await expect(dialog.getByRole('button', { name: 'Deploy service', exact: true })).toBeEnabled();
      await expect(dialog.getByLabel('Instance ID', { exact: true })).toHaveValue(defaults[kind].instance_id);
      expect(servers.some((server: { id: string }) => server.id === `${kind}-${defaults[kind].instance_id}`)).toBe(false);
      const fields = kind === 'diskio' ? [['RPC port', 'rpc_port']] : kind === 'access-server'
        ? [['Iceberg HTTP port', 'http_port'], ['S3 HTTP port', 's3_port'], ['Dataset HTTP port', 'dataset_port'], ['Health HTTP port', 'health_port']]
        : [['Management HTTP port', 'http_port'], ['RPC port', 'rpc_port']];
      for (const [field, key] of fields) await expect(dialog.getByLabel(field, { exact: true })).toHaveValue(String(defaults[kind][key]));
      if (kind === 'diskio') await expect(dialog.getByLabel('Disk group', { exact: true })).toHaveValue('1');
      if (kind === 'chunk-kv') {
        await expect(dialog.getByLabel('Metadata store', { exact: true })).toHaveValue('1');
        await expect(dialog.getByLabel('Journal metadata group', { exact: true })).toHaveValue('1');
      }
      await expect(dialog.getByLabel('Local deployment (reduced redundancy)')).not.toBeChecked();
      await dialog.getByRole('button', { name: 'Cancel', exact: true }).click();
      await expect(dialog).toHaveCount(0);
    }
  }
  const current = await request.get('/api/servers');
  expect(current.ok(), await current.text()).toBe(true);
  // Live health probes may change while a dialog is open; registration and PID must not.
  const registrations = (rows: Record<string, unknown>[]) => rows.map(({ health: _health, ...row }) => row);
  expect(registrations(await current.json())).toEqual(registrations(servers));
  expect(mutations).toEqual([]);
});
