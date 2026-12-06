// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import type { APIRequestContext, Page, Response } from '@playwright/test';
import { formatBytes } from '../../../src/utils/capacity';
import { expect } from '../realBackend';
import { diskBranch } from '../capacity';
import { step } from '../stepTimer';

export async function capacityWorkflow(page: Page, request: APIRequestContext) {
  await step('Capacity: runtime totals load automatically from Disk through Datacenter', async () => {
    // The totals are those of the usage the page last loaded. Services still allocate
    // while this runs, so a separate read can differ until the page loads again.
    const loaded: Promise<any>[] = [];
    const record = (response: Response) => {
      if (new URL(response.url()).pathname === '/api/diskdb/usage' && response.ok()) {
        loaded.push(response.finished().then(failure => failure ? null : response.json()));
      }
    };
    page.on('response', record);
    const response = await request.get('/api/hardware/capacity'); expect(response.ok(), await response.text()).toBe(true);
    const hardware = await response.json();
    const selected = hardware.disk_groups.find((group: any) => group.node_id === 1 && group.disk_count === 1);
    expect(selected).toBeDefined();
    await page.getByTestId('domain-cluster').click();
    const sidebar = page.getByRole('complementary', { name: 'Cluster tree sidebar' });
    await sidebar.getByRole('button', { name: 'datacenter', exact: true }).click();
    const branch = await diskBranch(page, 1, selected.disk_group_id);
    const summary = page.getByTestId('capacity-summary');
    const scopes = [
      { row: branch.disk, groups: [selected] }, { row: branch.group, groups: [selected] },
      { row: sidebar.getByTestId('tree-node-STORAGE-1').locator(':scope > [role="treeitem"]'), groups: hardware.disk_groups.filter((group: any) => group.node_id === 1) },
      { row: sidebar.getByTestId('tree-node-N-1').locator(':scope > [role="treeitem"]'), groups: hardware.disk_groups.filter((group: any) => group.node_id === 1) },
      { row: sidebar.getByTestId(`tree-node-R-${selected.rack_id}`).locator(':scope > [role="treeitem"]'), groups: hardware.disk_groups.filter((group: any) => group.rack_id === selected.rack_id) },
      { row: sidebar.getByRole('button', { name: 'datacenter', exact: true }), groups: hardware.disk_groups },
    ];
    for (const scope of scopes) {
      await scope.row.click();
      const total = scope.groups.reduce((sum: number, group: any) => sum + group.capacity_bytes, 0);
      await expect(summary.locator(':scope > div').filter({ hasText: 'Total Capacity' }).getByText(formatBytes(total), { exact: true })).toBeVisible();
      await expect(summary).not.toContainText('Unknown');
      await expect.poll(async () => {
        const usage = (await Promise.all(loaded)).filter(Boolean).at(-1);
        const reports = (usage?.disk_groups ?? []).filter((group: any) => scope.groups.some((item: any) => item.node_id === group.node_id && item.disk_group_id === group.disk_group_id));
        if (reports.length !== scope.groups.length) return `${reports.length} of ${scope.groups.length} disk groups loaded`;
        for (const [label, field] of [['Busy', 'busy_bytes'], ['Free', 'free_bytes']]) {
          const expected = formatBytes(reports.reduce((sum: number, group: any) => sum + group[field], 0));
          const shown = summary.locator(':scope > div').filter({ hasText: label });
          if (!await shown.getByText(expected, { exact: true }).isVisible()) return `${label} loaded as ${expected}, shown as ${await shown.innerText()}`;
        }
        return '';
      }, { intervals: [100] }).toBe('');
    }
    page.off('response', record);
  });
}
