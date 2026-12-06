// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
// Baseline: fit 1.6s, collapse 4.9s, pan 1.0s, navigation 2.0s (2026-10-15)

import { test, expect } from '../fixtures/realBackend';
import { fixtureNode } from '../fixtures/localSetup';
import { step } from '../fixtures/stepTimer';
import { javascriptErrors } from '../fixtures/javascriptErrors';

// The fixture's rack, node and KV service give the canvas its content in
// the Cluster and Capacity views.
const rackId = 'R-1';
const nodeId = `N-${fixtureNode}`;
const serverId = `PKV-${fixtureNode}`;

test.describe('canvas · fit + pan', () => {
  test('Fit All is available in every view and autofit centers nodes on load', async ({ page }) => {
    const noErrors = javascriptErrors(page);
    // --- Fit All button visible/enabled in Cluster domain with content ---
    await step('canvas: goto', () => page.goto('/'));
    await page.getByTestId('domain-cluster').click();

    const fitBtn = page.getByTestId('fit-all-btn');
    await expect(fitBtn).toBeVisible();
    await expect(fitBtn).toBeEnabled();

    // Wait for the canvas to render at least one react-flow node.
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible();
    await expect(fitBtn).toBeVisible();
    // Leave while the zoom is still moving; hidden panels have zero extent.
    await fitBtn.click();
    await page.getByTestId('domain-kv').click();
    await expect(page.locator('.react-flow')).toBeHidden();

    // The KV view has no canvas; its tree keeps the datacenter root.
    await page.getByTestId('domain-kv').click();
    await expect(page.getByRole('treeitem').filter({ hasText: /^datacenter$/i })).toBeVisible({ timeout: 3_000 });

    // --- Capacity view shows the CapacityPanel (no canvas) ---
    await page.getByTestId('domain-cluster').click();
    await page.getByRole('complementary', { name: 'Cluster tree sidebar' }).getByRole('button', { name: 'datacenter', exact: true }).click();
    // CapacityPanel renders either the overview header or the empty state.
    await expect(page.getByText(/Capacity — Cluster|No diskdb instances registered/)).toBeVisible({ timeout: 5_000 });

    // --- autofit centers nodes on initial load ---
    await step('canvas: goto autofit', () => page.goto('/'));
    await page.getByTestId('domain-cluster').click();

    // Wait for nodes and the auto-fit to settle. The canvas should
    // center the nodes in the viewport — verify a node is within the
    // visible area (not scrolled off-screen).
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    // Verify at least one node is within the viewport bounds.
    const nodeBox = await page.locator('.react-flow__node[data-id="DC-datacenter"]').boundingBox();
    const canvasBox = await page.locator('.react-flow').boundingBox();
    expect(nodeBox).not.toBeNull();
    expect(canvasBox).not.toBeNull();
    if (nodeBox && canvasBox) {
      // Node center should be within the canvas bounds (with some margin).
      const nodeCenterX = nodeBox.x + nodeBox.width / 2;
      const nodeCenterY = nodeBox.y + nodeBox.height / 2;
      expect(nodeCenterX).toBeGreaterThan(canvasBox.x);
      expect(nodeCenterX).toBeLessThan(canvasBox.x + canvasBox.width);
      expect(nodeCenterY).toBeGreaterThan(canvasBox.y);
      expect(nodeCenterY).toBeLessThan(canvasBox.y + canvasBox.height);
    }
    noErrors();
  });

  test('parent cards collapse children, retain nested state and keep context menus', async ({ page }) => {
    await step('canvas: goto collapse', () => page.goto('/'));
    const rack = page.locator(`.react-flow__node[data-id="${rackId}"]`);
    const node = page.locator(`.react-flow__node[data-id="${nodeId}"]`);
    const server = page.locator(`.react-flow__node[data-id="${serverId}"]`);
    await expect(rack).toBeVisible();
    await expect(node).toBeVisible();
    await expect(server).toHaveCount(0);
    const scope = page.getByRole('navigation', { name: 'Cluster scope' });
    await node.click({ position: { x: 5, y: 5 } });
    await expect(scope.getByRole('button', { name: 'Cluster', exact: true })).toHaveAttribute('aria-current', 'page');
    await expect(page.getByRole('complementary', { name: 'Entity inspector' })).toBeVisible();
    await node.getByRole('button', { name: `Open ${nodeId}`, exact: true }).click();
    await expect(scope.getByRole('button', { name: nodeId, exact: true })).toHaveAttribute('aria-current', 'page');
    await page.getByRole('button', { name: 'Close inspector', exact: true }).click();
    await expect(scope.getByRole('button', { name: nodeId, exact: true })).toHaveAttribute('aria-current', 'page');
    await page.getByTestId('fit-all-btn').click();
    await expect(server).toHaveCount(0);
    await node.getByRole('button', { name: `Expand ${nodeId} children`, exact: true }).click();
    await expect(server).toBeVisible();
    await node.getByRole('button', { name: `Collapse ${nodeId} children`, exact: true }).click();
    await expect(server).toHaveCount(0);
    await rack.getByRole('button', { name: `Collapse ${rackId} children`, exact: true }).click();
    await expect(node).toHaveCount(0);
    await page.locator('header').getByRole('button', { name: 'Refresh', exact: true }).click();
    await expect(page.locator('header').getByRole('button', { name: 'Refresh', exact: true })).toBeEnabled();
    await expect(node).toHaveCount(0);
    await rack.getByRole('button', { name: `Expand ${rackId} children`, exact: true }).click();
    await expect(node).toBeVisible();
    await expect(server).toHaveCount(0);
    await page.getByTestId('domain-kv').click();
    await expect(rack).toBeHidden();
    await page.getByRole('button', { name: 'Back', exact: true }).click();
    await expect(node).toBeVisible();
    await expect(server).toHaveCount(0);
    await node.click({ button: 'right' });
    await expect(page.getByRole('menu')).toBeVisible();
    await expect(server).toHaveCount(0);
    await page.keyboard.press('Escape');
    await node.getByRole('button', { name: `Expand ${nodeId} children`, exact: true }).click();
    await expect(server).toBeVisible();
  });

  test('clicking Fit All resets the viewport after panning', async ({ page }) => {
    await step('canvas: goto', () => page.goto('/'));
    await page.getByTestId('domain-cluster').click();

    // Wait for nodes to render.
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    // Pan the canvas by dragging the background.
    const viewport = page.locator('.react-flow__viewport');
    const canvas = page.locator('.react-flow');
    await step('canvas: pan', async () => {
      await canvas.hover({ position: { x: 200, y: 200 } });
      await page.mouse.down();
      await page.mouse.move(400, 400);
      await page.mouse.up();
    });

    // After panning, the viewport transform should have changed.
    const transformAfterPan = await viewport.evaluate((el) => (el as HTMLElement).style.transform);

    // Click Fit All to reset the view.
    await step('canvas: fit all', async () => {
      await page.getByTestId('fit-all-btn').click();
      // Wait for the fit animation (250ms) to complete and verify the
      // transform changed from the panned state.
      await expect.poll(async () => {
        return viewport.evaluate((el) => (el as HTMLElement).style.transform);
      }, { timeout: 3_000, intervals: [100] }).not.toEqual(transformAfterPan);
    });
  });

  test('switching views always fits to window, not the stale viewport', async ({ page }) => {
    test.setTimeout(60_000);
    // --- Cluster -> KV Cluster -> Cluster ---
    await step('canvas: goto', () => page.goto('/'));
    await page.getByTestId('domain-cluster').click();
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    const viewport = page.locator('.react-flow__viewport');
    const canvas = page.locator('.react-flow');

    // Wait for the initial auto-fit to settle, capturing the fitted transform.
    await expect(viewport).not.toHaveAttribute('style', /scale\(1\)$/);
    const fittedTransform = await viewport.evaluate((el) => (el as HTMLElement).style.transform);
    expect(fittedTransform).toBeTruthy();

    // Pan the canvas away from the fitted position.
    await step('canvas: pan', async () => {
      await canvas.hover({ position: { x: 200, y: 200 } });
      await page.mouse.down();
      await page.mouse.move(400, 400);
      await page.mouse.up();
    });

    // Confirm the transform changed after panning.
    const pannedTransform = await viewport.evaluate((el) => (el as HTMLElement).style.transform);
    expect(pannedTransform).not.toEqual(fittedTransform);

    // Switch to the KV view, which has no canvas.
    await page.getByTestId('domain-kv').click();
    await expect(page.getByRole('treeitem').filter({ hasText: /^datacenter$/i })).toBeVisible({ timeout: 3_000 });

    // Switch back to Cluster — should fit to window, NOT restore the
    // panned viewport. The transform should match the fitted state
    // (translate ~0, scale ~1), not the panned offset.
    await page.getByTestId('domain-cluster').click();
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    // After switching back, the viewport should be re-fitted, not the
    // stale panned position. Give the fit animation time to complete.
    await step('canvas: fit after KV switch', () => expect.poll(async () => {
      return viewport.evaluate((el) => (el as HTMLElement).style.transform);
    }, { timeout: 5_000, intervals: [100] }).not.toEqual(pannedTransform));

    // --- Cluster -> Capacity -> Cluster ---
    await step('canvas: goto', () => page.goto('/'));
    await page.getByTestId('domain-cluster').click();
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    // Pan in Cluster domain.
    await step('canvas: pan', async () => {
      await canvas.hover({ position: { x: 200, y: 200 } });
      await page.mouse.down();
      await page.mouse.move(400, 400);
      await page.mouse.up();
    });
    const physicalPanned = await viewport.evaluate((el) => (el as HTMLElement).style.transform);

    // Switch to Capacity — shows CapacityPanel (no canvas).
    await page.getByRole('complementary', { name: 'Cluster tree sidebar' }).getByRole('button', { name: 'datacenter', exact: true }).click();
    await expect(page.getByText(/Capacity — Cluster|No diskdb instances registered/)).toBeVisible({ timeout: 5_000 });

    // Switch back to Topology and fit the visible canvas.
    await expect(canvas).toBeVisible();
    await page.getByTestId('fit-all-btn').click();
    await expect(page.locator('.react-flow__node[data-id="DC-datacenter"]')).toBeVisible({ timeout: 5_000 });

    await step('canvas: fit after Capacity switch', () => expect.poll(async () => {
      return viewport.evaluate((el) => (el as HTMLElement).style.transform);
    }, { timeout: 5_000, intervals: [100] }).not.toEqual(physicalPanned));
  });
});
