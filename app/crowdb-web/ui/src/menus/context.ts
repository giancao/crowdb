// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
import type { Dispatch, SetStateAction } from 'react';
import type { Domain, CapacityUsageResponse } from '../types';
import type { CrowdbConsoleProps } from '../App';
export interface ConsoleDialogState {
    defaultServices?: { nodeId: number };
    addRack?: boolean;
    addNode?: { rackId: number };
    addStore?: boolean;
    addGroup?: { storeId: string };
    addReplica?: { storeId: string; groupId: string };
    replaceReplica?: { storeId: string; groupId: string; replicaId: string; nodeId?: string };
    addDiskGroup?: { nodeId: number };
    addDisk?: { nodeId: number; dgId: number };
    assignDiskGroup?: { rackId: number; nodeId: number; dgId: number; dgName?: string };
    deployServer?: { nodeId: number };
    deployDiskdb?: { nodeId: number } | null;
    deployAuxiliary?: { nodeId: number; kind: import('../services/client').AuxiliaryKind };
    delete?: { type: string; id: string | number; onDelete: () => Promise<void>; cascadeWarning?: string };
    initCluster?: boolean;
    compactZones?: { diskId: string; zoneCount?: number };
    rebuildBitmap?: { diskId: string; zoneCount?: number };
}
export interface MenuContext {
  readonly: boolean;
  managed: boolean;
  nodeManagement?: boolean;
  onAddNodeCandidate?: (rackId: number) => void;
  onManageNodeStorage?: (nodeId: number) => void;
  managementAuthorized: boolean;
  draftEditable?: boolean;
  clusterInitialized?: boolean;
  domain: Domain;
  physicalActive: boolean;
  modules: CrowdbConsoleProps['modules'];
  setDialog: Dispatch<SetStateAction<ConsoleDialogState>>;
  requestDelete: (type: string, id: string | number, onDelete: () => Promise<void>, warning?: string) => void;
  runMutation: (action: string, target: string, operation: () => Promise<unknown>, started?: string) => Promise<void>;
  serverNodeIds: Set<number>;
  diskdbNodeIds: Set<number>;
  allServers?: import('../api').ServerSummary[];
  capacityUsage: CapacityUsageResponse | null;
  /** Replicas their node reports as damaged, as `store:group:replica`. */
  damagedReplicas?: Set<string>;
  /** Members whose node does not answer, as `store:group:replica`. Group 0 has none here: its members change by hand. */
  unreachableReplicas?: Set<string>;
  /** Groups whose membership is changing, as `store:group`. */
  changingGroups?: Set<string>;
  /** Groups whose membership operation stopped and can be tried again, as `store:group`. */
  stoppedGroups?: Set<string>;
  /** Groups whose membership operation is being carried out and can be cancelled, as `store:group`. */
  cancellableGroups?: Set<string>;
}
