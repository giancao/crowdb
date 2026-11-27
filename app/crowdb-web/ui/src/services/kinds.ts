// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import type { DeploymentDefaults } from './useDeploymentDefaults';

export const serviceOrder = ['access-server', 'chunk-kv', 'chunkdb', 'diskdb', 'diskio', 'paxos-kv'] as const;
export type ServiceKind = typeof serviceOrder[number];
export const serviceLabels = {
  'access-server': 'crowdb-access-server',
  'chunk-kv': 'crowdb-chunk-kv',
  chunkdb: 'crowdb-chunk-db',
  diskdb: 'crowdb-disk-db',
  diskio: 'crowdb-disk-io',
  'paxos-kv': 'crowdb-paxos-kv',
} as const;
export type ServiceOverrides = Partial<Record<ServiceKind, Partial<Omit<DeploymentDefaults, 'instance_id'>>>>;
