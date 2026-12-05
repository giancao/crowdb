// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
// Baseline measured against the original cases on 2026-10-12.

import { test, expect } from '../fixtures/realBackend';
import { apiContext, addGroup, createStore } from '../fixtures/localSetup';
import { step } from '../fixtures/stepTimer';
import { containerControl } from '../fixtures/containerControl';
import { javascriptErrors } from '../fixtures/javascriptErrors';

test.describe('kv cluster · store + group CRUD', () => {
  // Baseline: 7.790s (2026-10-12)
  test('creates stores, groups and replicas through the UI against a real deployed server', async ({ page, baseURL }) => {
    const noErrors = javascriptErrors(page);
    // The fixture supplies three admitted release nodes and a ready Group 0.

    // --- store + group creation chain (store 57, groups 570 / 580) ---
    const chainApi = await apiContext(baseURL!);
    try {
      await step('store-group: create store+group UI', async () => {
        await page.goto('/');
        await page.getByTestId('domain-kv').click();
        const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });

        await aside.getByRole('button', { name: 'datacenter', exact: true }).click({ button: 'right' });
        await page.getByRole('menuitem', { name: 'Add Store', exact: true }).click();
        await expect(page.getByRole('dialog', { name: 'Add KV Store' })).toBeVisible();
        await page.getByLabel('KV Store ID (numeric)').fill('57');
        await page.getByLabel(/^1\b/).check();
        await page.getByRole('button', { name: /create kv store/i }).click();

        await expect(aside.getByText('S-57').first()).toBeVisible({ timeout: 3_000 });

        // The fixed datacenter root sits above stores in the KV domain.
        await expect(aside.getByRole('treeitem').filter({ hasText: /^datacenter$/ })).toBeVisible({ timeout: 3_000 });
        await expect(aside.getByRole('treeitem').first()).toHaveText(/datacenter/);

        // Add the first group via the store row context menu.
        await aside.getByText('S-57').first().click({ button: 'right' });
        await page.getByRole('menuitem', { name: /add group/i }).click();
        await expect(page.getByRole('dialog', { name: 'Add Group' })).toBeVisible();
        await page.getByLabel('Group ID (numeric)').fill('570');
        await page.getByLabel('Starting Replica ID (numeric)').fill('5700');
        await page.getByLabel(/^1\b/).check();
        await page.getByLabel(/^2\b/).check();
        await page.getByLabel(/^3\b/).check();
        await page.getByRole('button', { name: /create group/i }).click();

        // Expand the freshly-created store row (created after tree mount, so it
        // is collapsed by default) to reveal its groups.
        const store57 = page.getByRole('treeitem').filter({ hasText: 'S-57' });
        const expandStore57 = store57.getByRole('button', { name: 'Expand' });
        if (await expandStore57.count()) await expandStore57.click();
        await expect(aside.getByText('G-570').first()).toBeVisible({ timeout: 3_000 });

        // Verify parent-child: S-57 is expanded and G-570 is visible in the tree
        const store57Item = page.getByRole('treeitem').filter({ hasText: 'S-57' });
        await expect(store57Item).toHaveAttribute('aria-expanded', 'true');
        await expect(aside.getByText('G-570').first()).toBeVisible({ timeout: 3_000 });

        // Add a second group via the store row context menu.
        await aside.getByText('S-57').first().click({ button: 'right' });
        await page.getByRole('menuitem', { name: /add group/i }).click();
        await expect(page.getByRole('dialog', { name: 'Add Group' })).toBeVisible();
        await page.getByLabel('Group ID (numeric)').fill('570');
        await page.getByLabel('Starting Replica ID (numeric)').fill('5800');
        await page.getByLabel(/^1\b/).check();
        const rejected = page.waitForResponse(response => response.request().method() === 'POST' && response.url().endsWith('/api/stores/57/groups'));
        await page.getByRole('button', { name: /create group/i }).click();
        expect((await rejected).status()).toBe(409);
        const message = page.getByText(/^HTTP 409:/);
        await expect(message).toHaveCSS('pointer-events', 'auto');
        await expect(message).toHaveCSS('user-select', 'text');
        await message.click({ clickCount: 3 });
        const copied = await page.evaluate(() => window.getSelection()!.toString());
        expect(copied).toContain('HTTP 409:');
        await message.locator('../..').getByRole('button', { name: 'Close notification' }).click();
        await page.getByLabel('Group ID (numeric)').fill('580');
        await page.getByRole('button', { name: /create group/i }).click();

        await expect(aside.getByText('G-580').first()).toBeVisible({ timeout: 3_000 });
      });

      await step('store-group: verify API', async () => {
        const stores = await chainApi.get('/api/stores');
        expect(stores.ok(), await stores.text()).toBeTruthy();
        expect(await stores.json()).toEqual(expect.arrayContaining([expect.objectContaining({ store_id: 57 })]));

        const groups = await chainApi.get('/api/stores/57/groups');
        expect(groups.ok(), await groups.text()).toBeTruthy();
        expect(await groups.json()).toEqual(expect.arrayContaining([expect.objectContaining({ group_id: 570 }), expect.objectContaining({ group_id: 580 })]));
      });
    } finally {
      await chainApi.dispose();
    }

    // --- add a replica to an existing group (store 177, group 1770) ---
    // Reuse deployed servers while the metadata node stays available.
    await step('store-group: setup replica', async () => {
      // Seed a store with an initial group on node 2.
      await createStore(baseURL!, 177, [2]);
      await addGroup(baseURL!, 177, 1770, 17700, [2]);
    });

    const addReplicaApi = await apiContext(baseURL!);
    try {
      await step('store-group: add replica UI', async () => {
        await page.goto('/');
        await page.getByTestId('domain-kv').click();
        const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
        await expect(aside.getByText('G-1770').first()).toBeVisible({ timeout: 3_000 });

        // Right-click selects + targets the group (without toggling its expand,
        // so the existing replica row stays visible).
        await aside.getByText('G-1770').first().click({ button: 'right' });
        await page.getByRole('menuitem', { name: /add replica/i }).click();

        await expect(page.getByRole('dialog', { name: 'Add Replica' })).toBeVisible();
        await page.getByLabel('Node', { exact: true }).selectOption('3');
        await page.getByRole('button', { name: /add replica/i }).click();

        // Verify the new replica appears in the logical tree.
        await expect(aside.getByText('LR-17701')).toBeVisible({ timeout: 3_000 });
      });

      await step('store-group: verify replica API', async () => {
        // Verify backend: two replicas in the group.
        const response = await addReplicaApi.get('/api/stores/177/groups/1770/replicas');
        expect(response.ok(), await response.text()).toBeTruthy();
        const replicas = await response.json();
        expect(replicas).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ replica_id: 17700, node_id: 2 }),
            expect.objectContaining({ replica_id: 17701, node_id: 3 }),
          ]),
        );
      });
      noErrors();
    } finally {
      await addReplicaApi.dispose();
    }
  });

  // Baseline: 4.450s (2026-10-12)
  test('deletes a replica and a group through the UI and verifies the real backend', async ({ page, baseURL }) => {
    // --- delete a replica (store 77, group 770, replica 7700) ---
    await step('del-replica-group: setup replica', async () => {
      await createStore(baseURL!, 77, [1]);
      await addGroup(baseURL!, 77, 770, 7700, [1]);
    });

    const replicaApi = await apiContext(baseURL!);
    try {
      await step('del-replica-group: delete replica UI', async () => {
        await page.goto('/');
        await page.getByTestId('domain-kv').click();
        const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
        await expect(aside.getByText('LR-7700')).toBeVisible({ timeout: 3_000 });

        await aside.getByText('LR-7700').click({ button: 'right' });
        await page.getByRole('menuitem', { name: /delete replica/i }).click();
        await expect(page.getByRole('dialog', { name: 'Delete Replica' })).toBeVisible();
        await page.getByRole('button', { name: /delete replica/i }).click();

        await expect(aside.getByText('LR-7700')).toHaveCount(0, { timeout: 3_000 });
      });

      await step('del-replica-group: verify replica API', async () => {
        const response = await replicaApi.get('/api/stores/77/groups/770/replicas');
        if (response.status() === 404) {
          expect(await response.text()).toContain('group 770 in store 77 not found');
        } else {
          expect(response.ok(), await response.text()).toBeTruthy();
          expect(await response.json()).not.toEqual(expect.arrayContaining([expect.objectContaining({ replica_id: 7700 })]));
        }
      });
    } finally {
      await replicaApi.dispose();
    }

    // --- delete a group (store 88, group 880) ---
    await step('del-replica-group: setup group', async () => {
      await createStore(baseURL!, 88, [2]);
      await addGroup(baseURL!, 88, 880, 8800, [2]);
    });

    const groupApi = await apiContext(baseURL!);
    try {
      await step('del-replica-group: delete group UI', async () => {
        await page.goto('/');
        await page.getByTestId('domain-kv').click();
        const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
        await expect(aside.getByText('G-880').first()).toBeVisible({ timeout: 3_000 });

        await aside.getByText('G-880').first().click({ button: 'right' });
        await page.getByRole('menuitem', { name: /delete group/i }).click();
        await expect(page.getByRole('dialog', { name: 'Delete Group' })).toBeVisible();
        await page.getByRole('button', { name: /delete group/i }).click();

        await expect(aside.getByText('G-880')).toHaveCount(0, { timeout: 3_000 });
      });

      await step('del-replica-group: verify group API', async () => {
        const response = await groupApi.get('/api/stores/88/groups');
        expect(response.ok(), await response.text()).toBeTruthy();
        expect(await response.json()).not.toEqual(expect.arrayContaining([expect.objectContaining({ group_id: 880 })]));
      });
      const store = page.getByRole('complementary', { name: 'Cluster tree sidebar' })
        .getByTestId('tree-node-S-88').locator(':scope > [role="treeitem"]');
      await store.click({ button: 'right' });
      await page.getByRole('menuitem', { name: 'Delete Store', exact: true }).click();
      const remove = page.getByRole('dialog', { name: 'Delete Store', exact: true });
      await remove.getByRole('button', { name: 'Cancel', exact: true }).click();
      await expect(store).toBeVisible();
      await store.click({ button: 'right' });
      await page.getByRole('menuitem', { name: 'Delete Store', exact: true }).click();
      await remove.getByRole('button', { name: 'Delete Store', exact: true }).click();
      await expect(store).toHaveCount(0);
      const stores = await groupApi.get('/api/stores');
      expect(stores.ok(), await stores.text()).toBe(true);
      expect(await stores.json()).not.toEqual(expect.arrayContaining([expect.objectContaining({ store_id: 88 })]));

      // The ids the dialogs offer are accepted as they are: for a new store and its first group, and again
      // for the store that takes the place of one that was deleted. Nothing is typed into the dialogs.
      await step('del-replica-group: offered ids are accepted, also after a deletion', async () => {
        const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
        const offered = aside.getByTestId('tree-node-S-78').locator(':scope > [role="treeitem"]');
        for (const round of ['first', 'again']) {
          await aside.getByRole('button', { name: 'datacenter', exact: true }).click({ button: 'right' });
          await page.getByRole('menuitem', { name: 'Add Store', exact: true }).click();
          const addStore = page.getByRole('dialog', { name: 'Add KV Store' });
          // Store 77 is the highest in use; store 88 is gone.
          await expect(addStore.getByLabel('KV Store ID (numeric)'), round).toHaveValue('78', { timeout: 3_000 });
          await addStore.getByRole('button', { name: /create kv store/i }).click();
          await expect(offered, round).toBeVisible({ timeout: 3_000 });

          await offered.click({ button: 'right' });
          await page.getByRole('menuitem', { name: /add group/i }).click();
          const addGroupDialog = page.getByRole('dialog', { name: 'Add Group' });
          await expect(addGroupDialog.getByLabel('Group ID (numeric)'), round).toHaveValue('1', { timeout: 3_000 });
          await expect(addGroupDialog.getByLabel('Starting Replica ID (numeric)'), round).toHaveValue('1', { timeout: 3_000 });
          await addGroupDialog.getByRole('button', { name: /create group/i }).click();
          await expect.poll(async () => {
            const response = await groupApi.get('/api/stores/78/groups');
            return response.ok() ? (await response.json()).map((group: { group_id: number }) => group.group_id) : [];
          }, { message: round, timeout: 3_000, intervals: [100] }).toEqual([1]);
          if (round === 'again') break;

          await offered.click({ button: 'right' });
          await page.getByRole('menuitem', { name: 'Delete Store', exact: true }).click();
          await page.getByRole('dialog', { name: 'Delete Store', exact: true }).getByRole('button', { name: 'Delete Store', exact: true }).click();
          await expect(offered).toHaveCount(0);
        }
      });
    } finally {
      await groupApi.dispose();
    }
  });
});

test('confirms replacement of a damaged voter and removal of an unreachable voter', async ({ page, baseURL }) => {
  const api = await apiContext(baseURL!);
  const path = '/api/stores/7/groups/70';
  const aside = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
  const group = async () => {
    const response = await api.get(path);
    expect(response.ok(), await response.text()).toBeTruthy();
    return response.json();
  };
  const witness = async () => {
    const response = await api.get(path + '/kv/get?key=witness');
    expect(response.ok(), await response.text()).toBeTruthy();
    expect((await response.json()).value_utf8).toBe('chosen');
  };
  try {
    await page.goto('/');
    await page.getByTestId('domain-kv').click();
    // Replica 3 also exists in Group 0. Scope the menu to the business group.
    const groupItem = aside.getByTestId('tree-node-G-7-70');
    const replicaRow = (id: number) => groupItem.getByTestId(`tree-node-LR-7-70-${id}`).getByRole('treeitem');
    const openDeleteDialog = async (id: number) => {
      await expect(page.locator('.crowdb-console')).toHaveAttribute('data-management', 'authorized', { timeout: 30_000 });
      await replicaRow(id).click({ button: 'right' });
      await page.getByRole('menuitem', { name: 'Delete Replica', exact: true }).click();
      return page.getByRole('dialog', { name: 'Delete Replica' });
    };
    await expect(groupItem.getByTestId('replica-damaged')).toBeVisible();
    await replicaRow(3).click({ button: 'right' });
    await page.getByRole('menuitem', { name: 'Replace Damaged Replica…' }).click();
    const replace = page.getByRole('dialog', { name: 'Replace damaged replica 3?' });
    await expect(replace).toContainText('The damaged journal is kept');
    await replace.getByRole('button', { name: 'Replace Replica', exact: true }).click();
    await expect.poll(async () => {
      const result = await group();
      return result.state === 'healthy' && result.replicas.some((r: {replica_id: number, state: string}) =>
        r.replica_id === 4 && r.state === 'running');
    }, { timeout: 30_000, intervals: [100] }).toBe(true);
    await witness();
    const returned = replicaRow(4);
    // The replacement also displays unknown health while it is catching up.
    await expect(returned.getByTitle('Healthy', { exact: true })).toBeVisible({ timeout: 30_000 });
    const control = process.env.CROWDB_E2E_CONTROL;
    await containerControl(control, { action: 'pause', node: 2 });
    try {
      await expect.poll(async () => (await group()).replicas.find((r: {replica_id: number}) => r.replica_id === 4)?.state,
        { timeout: 10_000, intervals: [100] }).toBe('unknown');
      // The menu uses the sidebar snapshot. The health badge is icon-only,
      // while an unknown role has the same title and displays a question mark.
      const unknownHealth = returned.getByTitle('Unknown', { exact: true }).filter({ hasText: /^$/ });
      await expect(unknownHealth).toBeVisible({ timeout: 30_000 });
      const remove = await openDeleteDialog(4);
      await expect(remove).toContainText('The node of replica 4 does not answer.');
      await expect(remove).toContainText('2 voters remaining. Tolerated voter failures: 0.');
      await remove.getByRole('button', { name: 'Cancel' }).click();
      expect((await group()).replicas).toHaveLength(3);
      await openDeleteDialog(4);
      const request = page.waitForRequest(r => r.method() === 'DELETE' && r.url().endsWith('/replicas/4?unreachable=true'));
      await remove.getByRole('button', { name: 'Delete Replica' }).click();
      await request;
      await expect.poll(async () => (await group()).replicas.map((r: {replica_id: number}) => r.replica_id).sort(),
        { timeout: 30_000, intervals: [100] }).toEqual([1, 2]);
      await witness();
    } finally {
      await containerControl(control, { action: 'unpause', node: 2 });
    }
    await expect(page.getByRole('dialog', {name:'Delete Replica'})).toBeHidden({timeout:30_000});
    await expect(returned).toHaveCount(0, { timeout: 30_000 });
    const shrink = await openDeleteDialog(1);
    await expect(shrink).toContainText('1 voter remaining. Tolerated voter failures: 0.');
    await shrink.getByRole('button', { name: 'Cancel' }).click();
    expect((await group()).replicas).toHaveLength(2);
  } finally {
    await api.dispose();
  }
});
