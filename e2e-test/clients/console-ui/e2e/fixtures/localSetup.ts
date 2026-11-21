// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import { expect } from '@playwright/test';
import { apiContext, createRack } from './registrySetup';
export { apiContext, createRack };

/** The fixture admits its first node as node 1 of rack 1, named "rack", and forms Group 0 on it. */
export const fixtureNode = 1;
export const fixtureRack = 'R-1 (rack)';

async function post(baseURL: string, path: string, data: Record<string, unknown>, status = 201) {
  const api = await apiContext(baseURL);
  try {
    const response = await api.post(path, { data });
    expect(response.status(), await response.text()).toBe(status);
  } finally {
    await api.dispose();
  }
}

export async function createStore(baseURL: string, storeId: number, nodeIds: number[]) {
  await post(baseURL, '/api/stores', { store_id: storeId, nodes: nodeIds });
  const api = await apiContext(baseURL);
  try {
    await expect.poll(async () => {
      const response = await api.get(`/api/nodes/${nodeIds[0]}/stores`);
      expect(response.ok(), await response.text()).toBe(true);
      return (await response.json()).some((store: { store_id: number }) => store.store_id === storeId);
    }, { timeout: 15_000, intervals: [100] }).toBe(true);
  } finally {
    await api.dispose();
  }
}

export async function addGroup(baseURL: string, storeId: number, groupId: number, replicaId: number, nodeIds: number[]) {
  await post(baseURL, `/api/stores/${storeId}/groups`, { group_id: groupId, replica_id: replicaId, nodes: nodeIds });
}

/** Group 0 gives the replica its id: the next one above the group's. */
export async function addReplica(baseURL: string, storeId: number, groupId: number, nodeId: number) {
  // The request returns once the addition is recorded in Group 0; the group view says when its leader has done it.
  await post(baseURL, `/api/stores/${storeId}/groups/${groupId}/replicas`, { node_id: nodeId }, 202);
  const api = await apiContext(baseURL);
  try {
    await expect.poll(async () => {
      const response = await api.get(`/api/stores/${storeId}/groups/${groupId}`);
      return response.ok() ? (await response.json()).change?.step : undefined;
    }, { timeout: 10_000, intervals: [100] }).toBe('done');
  } finally {
    await api.dispose();
  }
}

/** The nodes use the default election settings: a round takes one to two seconds. */
export async function waitForLeader(baseURL: string, storeId: number, groupId: number, timeout = 10_000) {
  const api = await apiContext(baseURL);
  try {
    await expect.poll(async () => {
      const response = await api.get(`/api/stores/${storeId}/groups/${groupId}`);
      if (!response.ok()) return false;
      const group = await response.json();
      return group.replicas?.some((replica: { role: string }) => replica.role.toLowerCase() === 'leader')
        || Number(group.leader_id) > 0;
    }, { timeout, intervals: [100] }).toBe(true);
  } finally {
    await api.dispose();
  }
}
