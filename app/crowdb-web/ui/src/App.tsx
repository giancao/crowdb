import { PanelDivider } from './components/PanelDivider';
import { ClusterBreadcrumb } from './shell/ClusterBreadcrumb';
import { DISKDB_RPC_BASE } from './ports';
import { useClusterLayout } from './shell/useClusterLayout';
// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { Suspense, useState, useCallback, useMemo, lazy, useEffect, useRef } from 'react';
import { DomainProvider, useDomain } from './contexts/DomainContext';
import { SelectionProvider, useSelection, type SelectedEntity } from './contexts/SelectionContext';
import { ToastProvider, useToast } from './contexts/ToastContext';
import { ActivityProvider, useActivity } from './contexts/ActivityContext';
import { useNodeAuthority } from './data/useNodeAuthority';
import { useClusterTree } from './data/useClusterTree';
import { useServiceObservations } from './data/useServiceObservations';
import { useLogicalTree } from './data/useLogicalTree';
import { useCapacityTree } from './data/useCapacityTree';
import { Header, ClusterHealth } from './shell/Header';
import { Sidebar } from './shell/Sidebar';
import { DeployServiceDialog } from './services/DeployServiceDialog';
import { diskdbHealthForNodes, diskdbInstancesForNodes } from './services/observations';
import { ToastContainer } from './components/ToastContainer';
import { TreeNode } from './components/Tree';
import { ContextMenu, useContextMenu } from './components/ContextMenu';
import type { MenuTarget } from './topology/TopologyCanvas';
import { CandidateProvider, useNodeCandidates } from './shell/NodeCandidatesContext';
import {
  AddRackDialog,
  AddStoreDialog,
  AddGroupDialog,
  AddReplicaDialog,
  AddDiskGroupDialog,
  AssignDiskGroupDialog,
  DeployDiskdbDialog,
  ConfirmDeleteDialog,
  ReplaceReplicaDialog,
  InitClusterDialog,
  ZoneSelectDialog,
} from './components/dialogs';
import { Domain } from './types';
import type { ConsoleDialogState } from './menus/context';
import { useClusterMenus } from './menus/useClusterMenus';
import { useCapacityMenus } from './menus/useCapacityMenus';
import { setApiBase, compactDiskdbZones, rebuildDiskdbZoneBitmap } from './api';
import { diskdbPortDefaultsForNode, nextNumericId } from './components/dialogs/defaults';
import { buildCrowdbKVServers } from './data/crowdbKvServers';
import { isCrowdbKVServerAvailable } from './data/crowdbKvServers';
import { changeInProgress, changeStopped, isDamagedReplica, isUnreachableReplica, membershipChanging, replicaNodesInUse, toUiHealth } from './utils/entityDisplay';
import { ClusterView } from './views/ClusterView';
import { DeleteKvServerDialog } from './components/dialogs/DeleteKvServerDialog';
import { NodeStorage } from './storage/NodeStorage';
import type { CandidateSummary } from './storage/types';
import { KvView } from './views/KvView';
import { CapacityView } from './views/CapacityView';
import { ChunkBrowser } from './chunk/ChunkBrowser';
import { ChunkKvView } from './chunk-kv/ChunkKvView';
import { IcebergView } from './views/IcebergView';
import { DatasetView } from './views/DatasetView';
import { S3View } from './views/S3View';

const Inspector = lazy(() => import('./shell/Inspector').then((m) => ({ default: m.Inspector })));

export interface CrowdbConsoleProps {
  /** API prefix for all backend calls (default "/api"). */
  apiPrefix?: string;
  /** Mount hint for host routers (default "/"). Not used for navigation in v1. */
  basePath?: string;
  /** Opt feature areas in/out. */
  modules?: Partial<Record<'racks' | 'nodes' | 'stores' | 'groups' | 'replicas' | 'kv' | 'activity' | 'dataset', boolean>>;
  /** Initial domain (default Cluster). */
  initialDomain?: Domain;
  /** Structured event callback for host integration. */
  onEvent?: (event: { type: string; payload?: unknown }) => void;
}

interface BrowserPolling {
  topology_poll_ms: number;
  capacity_poll_ms: number;
  inactive_poll_ms: number;
}

function validPolling(value: unknown): value is BrowserPolling {
  if (!value || typeof value !== 'object') return false;
  const settings = value as Partial<BrowserPolling>;
  return [settings.topology_poll_ms, settings.capacity_poll_ms, settings.inactive_poll_ms]
    .every(delay => typeof delay === 'number' && Number.isInteger(delay) && delay > 0 && delay <= 2147483647);
}

function AppContent({ polling, apiPrefix = '/api', modules, onEvent }: CrowdbConsoleProps & { polling: BrowserPolling }) {
  const { domain: activeDomain, setDomain } = useDomain();
  const { snapshot: candidateSnapshot, candidates: candidateNodes } = useNodeCandidates();
  const { selectedEntity, scopeEntity, scopeForDomain, selectionForDomain, selectEntity, clearSelection } = useSelection();
  const [addNodeRequest, setAddNodeRequest] = useState<{ rackId: number; nonce: number }>();
  const openNodeCandidates = useCallback((rackId: number) => setAddNodeRequest({ rackId, nonce: Date.now() }), []);
  const domain = activeDomain;
  const capacityActive = activeDomain === Domain.Cluster && !!scopeEntity
    && ['Datacenter', 'Rack', 'Node', 'DiskGroup', 'Disk'].includes(scopeEntity.type)
    && scopeEntity.section !== 'services';
  const topologyActive = activeDomain === Domain.Cluster
    && !['DiskGroup', 'Disk'].includes(scopeEntity?.type ?? '')
    && scopeEntity?.section !== 'storage' && scopeEntity?.section !== 'candidates';
  const { success, error } = useToast();
  const { log } = useActivity();

  // Re-root data-plane traffic onto the host-provided apiPrefix. The
  // standalone mount also sets this pre-render in `main.tsx`; this keeps
  // an embedding host's prop authoritative.
  useEffect(() => {
    setApiBase(apiPrefix);
  }, [apiPrefix]);

  const [rememberedDiskdbPorts, setRememberedDiskdbPorts] = useState<number[]>([]);
  const [lastRefreshTime, setLastRefreshTime] = useState<Date>(new Date());
  const [refreshing, setRefreshing] = useState(false);
  const [candidateSummaries, setCandidateSummaries] = useState<Record<number, CandidateSummary>>({});
  const observeCandidates = useCallback((nodeId: number, summary: CandidateSummary) => {
    setCandidateSummaries(previous => {
      if (JSON.stringify(previous[nodeId]) === JSON.stringify(summary)) return previous;
      const entries = Object.entries({ ...previous, [nodeId]: summary }).sort((a, b) => b[1].observed_at_ms - a[1].observed_at_ms).slice(0, 64);
      return Object.fromEntries(entries);
    });
  }, []);
  const clusterLayout = useClusterLayout(activeDomain === Domain.Cluster, !!selectedEntity);
  const { sidebarWidth, propertiesWidth: inspectorWidth, setSidebar: setSidebarWidth, setProperties: setInspectorWidth } = clusterLayout;
  const [canvasFocusRequest, setCanvasFocusRequest] = useState<{ targetId: string; subtree: boolean; nonce: number } | null>(null);
  // Cross-jumps replace the destination scope once. Manual switches retain
  // each domain's selection.
  const pendingSelectionRef = useRef<SelectedEntity | null>(null);
  const [chunkRequest, setChunkRequest] = useState<{ id: string; nonce: number } | undefined>();

  useEffect(() => {
    if (pendingSelectionRef.current) {
      const pending = pendingSelectionRef.current;
      pendingSelectionRef.current = null;
      selectEntity(pending, false);
    }
    setCanvasFocusRequest(null);
  }, [domain, clearSelection, selectEntity]);

  const [dialog, setDialog] = useState<ConsoleDialogState>({});

  const { menuState, openMenu, closeMenu } = useContextMenu();

  const nodeAuthority = useNodeAuthority();
  useEffect(() => { setCandidateSummaries({}); }, [nodeAuthority?.cluster_id]);
  const managementAuthorized = nodeAuthority?.available === true;
  const draftEditable = nodeAuthority?.phase === 'unbound_draft';
  // Nothing is edited while Group 0 does not answer, except the draft of a node that has no cluster yet.
  const readonly = !managementAuthorized && !draftEditable;
  const ownsSidebar = domain === Domain.Dataset || domain === Domain.Iceberg || domain === Domain.S3 || (domain === Domain.Chunk || domain === Domain.ChunkKV);
  const physicalActive = domain === Domain.Cluster;
  const { racks, nodes, nodeStores, nodeHealthById, nodeDiskGroups: clusterDiskGroups, loadNodeDisks, loadGroupDisks, loading: physLoading, error: physError, refresh: refreshPhysical } = useClusterTree({
    enabled: true,
    recursive: 2,
    pollIntervalActive: polling.topology_poll_ms,
    pollIntervalInactive: polling.inactive_poll_ms,
  });
  const { stores, groups, loading: logLoading, error: logError, refresh: refreshLogical } = useLogicalTree({
    enabled: true,
    recursive: 2,
    pollIntervalActive: polling.topology_poll_ms,
    pollIntervalInactive: polling.inactive_poll_ms,
  });
  const { instances: diskdbInstances, usage: capacityUsage, hardwareCapacity, scanStatus: capacityScanStatus, loading: capLoading, error: capError, refresh: refreshCapacity, refreshRuntime: observeCapacityRuntime } = useCapacityTree({
    enabled: domain === Domain.Capacity || domain === Domain.Cluster,
    observeRuntime: capacityActive,
    diskGroupId: scopeForDomain(Domain.Cluster)?.parentIds?.disk_group_id !== undefined
      ? Number(scopeForDomain(Domain.Cluster)!.parentIds!.disk_group_id)
      : scopeForDomain(Domain.Cluster)?.type === 'DiskGroup' ? Number(scopeForDomain(Domain.Cluster)!.id) : undefined,
    diskId: scopeForDomain(Domain.Cluster)?.type === 'Disk' ? scopeForDomain(Domain.Cluster)!.id : undefined,
    pollIntervalActive: polling.capacity_poll_ms,
    pollIntervalInactive: polling.inactive_poll_ms,
  });

  const nodeDiskGroups = clusterDiskGroups;
  const diskSelection = scopeForDomain(Domain.Cluster);
  const clusterSelection = scopeForDomain(Domain.Cluster);
  const workspaceNode = activeDomain === Domain.Cluster && clusterSelection?.type === 'Node' && (clusterSelection.section === 'storage' || clusterSelection.section === 'candidates')
    ? nodes.find(node => String(node.id) === clusterSelection.id) : undefined;
  useEffect(() => {
    const selected = capacityActive ? diskSelection : physicalActive ? clusterSelection : null;
    const nodeId = selected?.type === 'Node' ? Number(selected.id) : Number(selected?.parentIds?.node_id);
    if (!Number.isFinite(nodeId)) return;
    void loadNodeDisks(nodeId);
    const groupId = selected?.type === 'DiskGroup' ? Number(selected.id) : Number(selected?.parentIds?.disk_group_id);
    if (Number.isFinite(groupId)) void loadGroupDisks(nodeId, groupId);
  }, [capacityActive, physicalActive, diskSelection, clusterSelection, loadNodeDisks, loadGroupDisks]);
  useEffect(() => {
    if (!dialog.deployAuxiliary) return;
    void loadNodeDisks(dialog.deployAuxiliary.nodeId);
  }, [dialog.deployAuxiliary, loadNodeDisks]);
  const existingDiskGroupIds = useMemo(
    () => Array.from(new Set([
      ...Object.values(nodeDiskGroups).flatMap((entry) => entry.diskGroups.map((dg) => dg.id)),
      ...(hardwareCapacity?.disk_groups || []).map((group) => group.disk_group_id),
    ])),
    [nodeDiskGroups, hardwareCapacity],
  );

  const loading = physLoading || logLoading || capLoading;
  const dataError = (domain === Domain.Cluster ? physError ?? (capacityActive ? capError : null) : domain === Domain.KV ? logError : null);
  const servers = useMemo(() => buildCrowdbKVServers(nodes, racks), [nodes, racks]);
  const { servers: allServers, refresh: refreshAllServers } = useServiceObservations(
    physicalActive || capacityActive || domain === Domain.Chunk || domain === Domain.ChunkKV, error);
  const diskdbNodeIds = useMemo(
    () => new Set([...allServers.filter((s) => s.service_type === 'diskdb' && s.node_id != null).map((s) => s.node_id!), ...nodes.filter(node => node.diskdb_server).map(node => node.id)]),
    [allServers, nodes],
  );
  const diskdbHealthById = useMemo(() => diskdbHealthForNodes(allServers, nodes), [allServers, nodes]);
  const diskdbInstanceIdByNodeId = useMemo(() => diskdbInstancesForNodes(allServers, nodes, diskdbInstances),
    [allServers, diskdbInstances, nodes]);
  // Cluster is initialized once the system store (store 0) exists.
  const clusterInitialized = useMemo(
    () => stores.some((s) => String(s.store_id) === '0'),
    [stores],
  );

  const handleRefresh = useCallback(async () => {
    setRefreshing(true);
    try {
      await Promise.all([refreshPhysical(), refreshLogical(), refreshCapacity(), refreshAllServers()]);
      setLastRefreshTime(new Date());
    } finally {
      setRefreshing(false);
    }
  }, [refreshPhysical, refreshLogical, refreshCapacity, refreshAllServers]);

  const clusterHealth: ClusterHealth = useMemo(() => {
    if (dataError) return capacityActive && !physError ? 'Degraded' : 'Failed';
    const statuses = [
      ...groups.map((g) => toUiHealth(String((g as any).state || (g as any).health || ''))),
      ...nodes.map((node) => toUiHealth(String(node.kv_server?.health || ''))),
      ...allServers.map((server) => toUiHealth(server.health)),
    ];
    if (statuses.length === 0) return 'Unknown';
    if (statuses.some((status) => status === 'Failed')) return 'Failed';
    if (statuses.some((status) => status === 'Degraded')) return 'Degraded';
    if (statuses.every((status) => status === 'Healthy')) return 'Healthy';
    return 'Unknown';
  }, [groups, nodes, allServers, dataError, capacityActive, physError]);

  // After cluster init succeeds, refresh the tree so the system group
  // appears. Init only bootstraps store 0 / group 0; store creation is
  // a separate step in the Datacenter context menu.
  const handleInitSuccess = useCallback(async () => {
    await handleRefresh();
    setDialog((d) => ({ ...d, initCluster: false }));
  }, [handleRefresh]);

  /** Run a mutation, surface toast + activity, then refresh. */
  const runMutation = useCallback(
    // `started` names a request that only starts its work: the outcome of the work is shown by the views.
    async (action: string, target: string, fn: () => Promise<unknown>, started?: string) => {
      try {
        await fn();
        log({ action, target, status: 'Success' });
        success(`${started ?? action}: ${target}`);
        onEvent?.({ type: 'mutation', payload: { action, target } });
        await handleRefresh();
      } catch (err) {
        const msg = err instanceof Error ? err.message : 'failed';
        log({ action, target, status: 'Failed', message: msg });
        error(`${action} failed: ${msg}`);
      }
    },
    [log, success, error, onEvent, handleRefresh],
  );

  const requestDelete = useCallback(
    (type: string, id: string | number, onDelete: () => Promise<void>, cascadeWarning?: string) => {
      setDialog((d) => ({ ...d, delete: { type, id, onDelete, cascadeWarning } }));
    },
    [],
  );

  const openNodeStorage = useCallback((nodeId: number) => {
    const node = nodes.find(node => node.id === nodeId);
    if (node) selectEntity({ domain: Domain.Cluster, type: 'Node', id: String(node.id), parentIds: { rack_id: node.rack_id }, section: 'storage' });
  }, [nodes, selectEntity]);
  // Groups whose membership is changing, for the menus of the group and its replicas.
  const changingGroups = useMemo(() => new Set(groups
    .filter((group) => membershipChanging(group))
    .map((group) => `${group.store_id}:${group.group_id}`)), [groups]);
  // Groups whose operation in Group 0 can be tried again or cancelled. The change of Group 0 itself is no such operation: it has no id.
  const stoppedGroups = useMemo(() => new Set(groups
    .filter((group) => group.change?.id != null && changeStopped(group.change))
    .map((group) => `${group.store_id}:${group.group_id}`)), [groups]);
  const cancellableGroups = useMemo(() => new Set(groups
    .filter((group) => group.change?.id != null && changeInProgress(group.change))
    .map((group) => `${group.store_id}:${group.group_id}`)), [groups]);
  // Members whose node does not answer: they can be taken out without it. Not those of Group 0.
  const unreachableReplicas = useMemo(() => new Set(groups
    .filter((group) => !(String(group.store_id) === '0' && String(group.group_id) === '0'))
    .flatMap((group) => (group.replicas || [])
      .filter((replica) => isUnreachableReplica(replica))
      .map((replica) => `${group.store_id}:${group.group_id}:${replica.replica_id}`))), [groups]);
  // Replicas their node reports as damaged, for the menu of the replica.
  const damagedReplicas = useMemo(() => new Set(groups.flatMap((group) => (group.replicas || [])
    .filter((replica) => isDamagedReplica(replica))
    .map((replica) => `${group.store_id}:${group.group_id}:${replica.replica_id}`))), [groups]);

  const menuContext = { onAddNodeCandidate: openNodeCandidates, onManageNodeStorage: openNodeStorage, managementAuthorized, draftEditable, clusterInitialized, domain: activeDomain, physicalActive: activeDomain === Domain.Cluster, modules, requestDelete, runMutation, diskdbNodeIds, allServers, setDialog, capacityUsage, groups, damagedReplicas, unreachableReplicas, changingGroups, stoppedGroups, cancellableGroups };
  const buildMenuItems = useClusterMenus(menuContext);
  const buildCapacityMenuItems = useCapacityMenus(menuContext);

  const onTreeContextMenu = useCallback(
    (node: TreeNode, event: React.MouseEvent) => {
      const target: MenuTarget = {
        type: node.type,
        id: node.rawId != null ? String(node.rawId) : node.id,
        rawId: node.rawId,
        parentIds: node.parentIds,
        label: node.label,
        serviceType: node.serviceType,
      };
      const items = target.type === 'Disk' || target.type === 'DiskGroup' ? buildCapacityMenuItems(target) : buildMenuItems(target);
      if (items.length > 0) openMenu(event, items);
    },
    [buildMenuItems, buildCapacityMenuItems, capacityActive, openMenu],
  );

  const onCanvasContextMenu = useCallback(
    (target: MenuTarget, event: React.MouseEvent) => {
      const items = target.type === 'Disk' || target.type === 'DiskGroup' ? buildCapacityMenuItems(target) : buildMenuItems(target);
      if (items.length > 0) openMenu(event, items);
    },
    [buildMenuItems, buildCapacityMenuItems, capacityActive, openMenu],
  );

  const onTreeNodeClick = useCallback((node: TreeNode) => {
    setCanvasFocusRequest({ targetId: node.section ? `N-${node.rawId}` : node.id, subtree: true, nonce: Date.now() });
  }, []);

  const handleAdd = useCallback(() => {
    if (readonly) return;
    if (physicalActive || capacityActive) setDialog((d) => ({ ...d, addRack: true }));
    else if (!clusterInitialized) setDialog((d) => ({ ...d, initCluster: true }));
    else if (managementAuthorized) setDialog((d) => ({ ...d, addStore: true }));
  }, [readonly, physicalActive, capacityActive, clusterInitialized, managementAuthorized]);

  const closeDialogs = useCallback(() => setDialog({}), []);

  const kvEnabled = modules?.kv !== false;

  const rackIds = useMemo(() => racks.map((r) => r.id), [racks]);
  const deployDiskdbDefaults = useMemo(() => {
    if (!dialog.deployDiskdb?.nodeId) return String(DISKDB_RPC_BASE);
    return diskdbPortDefaultsForNode(
      diskdbInstances,
      dialog.deployDiskdb.nodeId,
      undefined,
      rememberedDiskdbPorts,
    );
  }, [dialog.deployDiskdb?.nodeId, diskdbInstances, rememberedDiskdbPorts]);

  const storeDialogDefaults = useMemo(() => {
    const availableNodeIds = servers.filter((server) => isCrowdbKVServerAvailable(server)).map((server) => server.node_id);
    const defaultNodeIds = availableNodeIds.length <= 7 ? availableNodeIds : availableNodeIds.slice(0, 3);
    return {
      storeId: nextNumericId(stores.map((s) => String(s.store_id)), 1),
      nodeIds: defaultNodeIds.length > 0 ? defaultNodeIds : (nodes[0] ? [nodes[0].id] : []),
    };
  }, [nodes, servers, stores]);

  const groupDialogDefaults = useMemo(() => {
    const defaults: Record<string, { groupId: string; replicaId: string; nodeIds: number[] }> = {};
    const activeNodeIds = servers
      .filter((server) => isCrowdbKVServerAvailable(server))
      .map((server) => server.node_id);
    for (const store of stores) {
      const storeId = String(store.store_id);
      const groupsInStore = groups.filter((g) => String(g.store_id) === storeId);
      const groupId = nextNumericId(groupsInStore.map((g) => String(g.group_id)), 1);

      const replicaIds: string[] = [];
      for (const group of groupsInStore) {
        for (const replica of group.replicas || []) {
          replicaIds.push(String(replica.replica_id));
        }
      }

      const replicaId = nextNumericId(replicaIds, 1);
      const storeNodeIds = store.nodes.filter((nodeId) => activeNodeIds.includes(nodeId));
      const nodeIds = storeNodeIds.length > 0 ? storeNodeIds : activeNodeIds.slice(0, 3);

      defaults[storeId] = { groupId, replicaId, nodeIds };
    }
    return defaults;
  }, [groups, nodes, servers, stores]);

  const replicaDialogDefaults = useMemo(() => {
    const defaults: Record<string, { nodeId: number }> = {};

    for (const group of groups) {
      const key = `${group.store_id}:${group.group_id}`;
      const usedNodeIds = replicaNodesInUse(group);
      const preferredNode =
        servers.find((server) => !usedNodeIds.has(server.node_id))?.node_id ||
        servers[0]?.node_id ||
        nodes[0];

      defaults[key] = {
        nodeId: typeof preferredNode === 'number' ? preferredNode : (preferredNode?.id ?? 0),
      };
    }

    return defaults;
  }, [groups, nodes, servers]);

  const replicaDialogNodeInfo = useMemo(() => {
    const info: Record<string, { allNodes: typeof nodes; usedNodeIds: Set<number> }> = {};

    for (const group of groups) {
      const key = `${group.store_id}:${group.group_id}`;
      const usedNodeIds = replicaNodesInUse(group);
      info[key] = { allNodes: nodes, usedNodeIds };
    }

    return info;
  }, [groups, nodes]);

  if (!nodeAuthority) {
    return <div role="status" className="tw-p-6 tw-text-muted">Loading cluster authority…</div>;
  }

  return (
    <div className="tw-min-h-screen tw-bg-bg tw-text-text crowdb-console" data-management={managementAuthorized ? 'authorized' : draftEditable ? 'draft' : 'readonly'}>
      <Header
        datasetEnabled={modules?.dataset !== false}
        clusterHealth={clusterHealth}
        onRefresh={handleRefresh}
        refreshing={refreshing}
        onShowTopology={() => {}}
      />

      <div hidden={ownsSidebar || clusterLayout.hidden}><Sidebar
        addNodeRequest={addNodeRequest}
        onCandidatesChanged={handleRefresh}
        nodeAuthority={nodeAuthority}
        allServers={allServers}
        racks={racks}
        servers={servers}
        stores={stores}
        nodeStores={nodeStores}
        nodeHealthById={nodeHealthById}
        loading={loading}
        readonly={readonly}
        width={sidebarWidth}
        clusterInitialized={clusterInitialized}
        onNodeClick={onTreeNodeClick}
        onNodeContextMenu={onTreeContextMenu}
        onAdd={handleAdd}
        diskdbInstances={diskdbInstances}
        capacityUsage={capacityUsage}
        hardwareCapacity={hardwareCapacity}
        nodeDiskGroups={nodeDiskGroups}
        onLoadNodeDisks={loadNodeDisks}
        onLoadGroupDisks={loadGroupDisks}
        diskdbNodeIds={diskdbNodeIds}
        diskdbHealthById={diskdbHealthById}
        diskdbInstanceIdByNodeId={diskdbInstanceIdByNodeId}
        candidateSummaries={candidateSummaries}
        candidateHasNodes={!candidateSnapshot || candidateNodes.length > 0}
      /></div>

      {!ownsSidebar && !clusterLayout.hidden && !clusterLayout.overlayNavigation && <PanelDivider fixed side="left" width={sidebarWidth} onResize={setSidebarWidth}
        min={activeDomain === Domain.Cluster ? 200 : 220} max={clusterLayout.sidebarMax} />}

      <main
        className="tw-mt-14 tw-h-[calc(100vh-3.5rem)] tw-flex tw-flex-col tw-min-h-0"
        style={{
          marginLeft: ownsSidebar || clusterLayout.hidden || clusterLayout.overlayNavigation ? 0 : sidebarWidth,
          marginRight: selectedEntity && !ownsSidebar && !clusterLayout.drawer ? inspectorWidth : 0,
        }}
      >
        {(dataError || nodeAuthority?.phase === 'authority_unavailable') && <div role="alert" className="tw-shrink-0 tw-border-b tw-border-failed/30 tw-bg-failed/10 tw-px-4 tw-py-2 tw-text-sm tw-text-failed">
          {nodeAuthority?.phase === 'authority_unavailable' ? 'Group 0 unavailable · confirmed view is stale'
            : capacityActive ? `${dataError!.message} — retrying` : 'Backend unreachable — retrying'}
        </div>}
        {activeDomain === Domain.Cluster && <ClusterBreadcrumb />}
        <div hidden={domain !== Domain.Cluster} className="tw-flex-1 tw-min-h-0 tw-overflow-auto" data-testid="cluster-workspace" data-navigation-scroll="cluster-workspace">
          <section aria-label="Topology" hidden={!topologyActive} className="tw-min-h-[360px]" style={{ height: capacityActive ? '50vh' : '100%' }}>
            <ClusterView active={topologyActive} scope={Domain.Cluster}
              allServers={allServers} racks={racks} nodes={nodes} servers={servers} stores={stores}
              viewportWidthKey={selectedEntity && !ownsSidebar && !clusterLayout.drawer ? inspectorWidth : 0}
              nodeStores={nodeStores} nodeHealthById={nodeHealthById}
              diskdbNodeIds={diskdbNodeIds} diskdbInstances={diskdbInstances}
              diskdbInstanceIdByNodeId={diskdbInstanceIdByNodeId} nodeDiskGroups={nodeDiskGroups}
              refreshToken={lastRefreshTime.getTime()} focusRequest={canvasFocusRequest}
              onFocusChange={targetId => setCanvasFocusRequest({ targetId, subtree: true, nonce: Date.now() })}
              onEntityContextMenu={onCanvasContextMenu} />
          </section>
          <section aria-label="Capacity" hidden={!capacityActive} className="tw-border-t tw-border-border">
            <CapacityView active={capacityActive} instances={diskdbInstances} usage={capacityUsage}
              hardwareCapacity={hardwareCapacity} scanStatus={capacityScanStatus} loading={capLoading}
              readonly={readonly}
              onManageDisk={clusterSelection?.type === 'Disk' ? () => openNodeStorage(Number(clusterSelection.parentIds?.node_id)) : undefined}
              onRefresh={clusterSelection?.type === 'Disk' || clusterSelection?.type === 'DiskGroup' ? refreshCapacity : observeCapacityRuntime}
              selectedEntity={clusterSelection} />
          </section>
          {workspaceNode && <div className="tw-p-4"><NodeStorage key={workspaceNode.id}
            nodeId={workspaceNode.id} rackId={workspaceNode.rack_id} active readonly={readonly}
            ready={managementAuthorized} inventory={nodeDiskGroups[workspaceNode.id]}
            addToGroup={dialog.addDisk?.nodeId === workspaceNode.id ? { id: dialog.addDisk.dgId, close: closeDialogs } : undefined}
            hardware={hardwareCapacity} usage={capacityUsage} loadGroup={loadGroupDisks}
            candidatesOnly={clusterSelection?.section === 'candidates'} onCandidates={observeCandidates}
            onAddGroup={() => setDialog(previous => ({ ...previous, addDiskGroup: { nodeId: workspaceNode.id } }))} />
          </div>}
        </div>
        {kvEnabled && (
          <div hidden={domain !== Domain.KV} className="tw-flex-1 tw-min-h-0"><KvView active={domain === Domain.KV} stores={stores} selectedEntity={selectionForDomain(Domain.KV)} readonly={readonly} backendError={!!logError} loading={logLoading} /></div>
        )}
        <div data-testid="chunk-page" hidden={domain !== Domain.Chunk} className="tw-flex-1 tw-min-h-0"><ChunkBrowser stores={stores} racks={racks} nodes={nodes} servers={allServers} active={domain === Domain.Chunk} openRequest={chunkRequest}
          onPlacement={entity => { pendingSelectionRef.current = entity; setDomain(entity.domain); }}
        /></div>
        <div hidden={domain !== Domain.ChunkKV} className="tw-flex-1 tw-min-h-0"><ChunkKvView
          active={domain === Domain.ChunkKV} racks={racks} nodes={nodes} servers={allServers}
          onChunk={id => { setChunkRequest(previous => ({ id, nonce: (previous?.nonce ?? 0) + 1 })); setDomain(Domain.Chunk); }}
        /></div>
        <div hidden={domain !== Domain.Iceberg} className="tw-flex-1 tw-min-h-0"><IcebergView active={domain === Domain.Iceberg} /></div>
        {modules?.dataset !== false && <div hidden={domain !== Domain.Dataset} className="tw-flex-1 tw-min-h-0"><DatasetView active={domain === Domain.Dataset} showActivity={modules?.activity !== false} /></div>}
        <div hidden={domain !== Domain.S3} className="tw-flex-1 tw-min-h-0"><S3View active={domain === Domain.S3}
          onChunk={id => { setChunkRequest(previous => ({ id, nonce: (previous?.nonce ?? 0) + 1 })); setDomain(Domain.Chunk); }} /></div>
      </main>

      {!ownsSidebar && <Suspense fallback={null}>
        <Inspector nodeAuthority={nodeAuthority} drawer={clusterLayout.drawer} readonly={readonly} allServers={allServers} modules={modules} nodes={nodes} racks={racks} servers={servers} stores={stores} capacityUsage={capacityUsage} hardwareCapacity={hardwareCapacity} diskdbInstances={diskdbInstances} width={inspectorWidth} pendingSelectionRef={pendingSelectionRef} />
      </Suspense>}

      {selectedEntity && !ownsSidebar && !clusterLayout.drawer && <PanelDivider fixed side="right" width={inspectorWidth} onResize={setInspectorWidth}
        min={activeDomain === Domain.Cluster ? 280 : 220} max={clusterLayout.propertiesMax} />}

      {menuState && <ContextMenu items={menuState.items} position={menuState.position} onClose={closeMenu} />}

      {/* Dialogs */}
      <AddRackDialog
        isOpen={!!dialog.addRack}
        onClose={closeDialogs}
        existingRackIds={rackIds.map(String)}
        onSuccess={handleRefresh}
      />
      <InitClusterDialog
        preparedNodes={draftEditable}
        isOpen={!!dialog.initCluster}
        onClose={closeDialogs}
        nodes={nodes}
        servers={servers}
        defaultNodeIds={draftEditable ? [] : storeDialogDefaults.nodeIds}
        onSuccess={handleInitSuccess}
      />
      <AddStoreDialog
        isOpen={!!dialog.addStore}
        onClose={closeDialogs}
        nodes={nodes}
        servers={servers}
        defaultStoreId={storeDialogDefaults.storeId}
        defaultNodeIds={storeDialogDefaults.nodeIds}
        onSuccess={handleRefresh}
      />
      {dialog.addGroup && (
        <AddGroupDialog
          isOpen
          onClose={closeDialogs}
          storeId={dialog.addGroup.storeId}
          stores={stores}
          nodes={nodes}
          servers={servers}
          defaultGroupId={groupDialogDefaults[dialog.addGroup.storeId]?.groupId || '1'}
          defaultReplicaId={groupDialogDefaults[dialog.addGroup.storeId]?.replicaId || '1'}
          defaultNodeIds={groupDialogDefaults[dialog.addGroup.storeId]?.nodeIds || []}
          onSuccess={handleRefresh}
        />
      )}
      {dialog.addReplica && (
        <AddReplicaDialog
          isOpen
          onClose={closeDialogs}
          storeId={dialog.addReplica.storeId}
          groupId={dialog.addReplica.groupId}
          nodes={replicaDialogNodeInfo[`${dialog.addReplica.storeId}:${dialog.addReplica.groupId}`]?.allNodes || []}
          usedNodeIds={replicaDialogNodeInfo[`${dialog.addReplica.storeId}:${dialog.addReplica.groupId}`]?.usedNodeIds || new Set()}
          defaultNodeId={replicaDialogDefaults[`${dialog.addReplica.storeId}:${dialog.addReplica.groupId}`]?.nodeId ?? 0}
          onSuccess={handleRefresh}
        />
      )}
      {dialog.replaceReplica && (
        <ReplaceReplicaDialog
          isOpen
          onClose={closeDialogs}
          storeId={dialog.replaceReplica.storeId}
          groupId={dialog.replaceReplica.groupId}
          replicaId={dialog.replaceReplica.replicaId}
          nodeId={dialog.replaceReplica.nodeId}
          runMutation={runMutation}
        />
      )}
      {dialog.deleteKv && <DeleteKvServerDialog key={dialog.deleteKv.nodeId} {...dialog.deleteKv} groups={groups}
        onClose={closeDialogs} onDeleted={() => {
          const action = `Delete ${dialog.deleteKv!.label}`;
          const target = `Node ${dialog.deleteKv!.nodeId}`;
          log({ action, target, status: 'Success' });
          success(`${action}: ${target}`);
          onEvent?.({ type: 'mutation', payload: { action, target } });
          setDialog(current => current.deleteKv === dialog.deleteKv ? {} : current);
          void handleRefresh();
        }} />}
      {dialog.delete && (
        <ConfirmDeleteDialog
          isOpen
          onClose={closeDialogs}
          resourceType={dialog.delete.type}
          resourceId={String(dialog.delete.id)}
          onDelete={dialog.delete.onDelete}
          cascadeWarning={dialog.delete.cascadeWarning}
        />
      )}
      {dialog.addDiskGroup && (
        <AddDiskGroupDialog
          isOpen
          onClose={closeDialogs}
          nodeId={dialog.addDiskGroup.nodeId}
          existingDgIds={existingDiskGroupIds}
          onSuccess={handleRefresh}
        />
      )}
      {dialog.assignDiskGroup && (
        <AssignDiskGroupDialog
          isOpen
          onClose={closeDialogs}
          rackId={dialog.assignDiskGroup.rackId}
          nodeId={dialog.assignDiskGroup.nodeId}
          dgId={dialog.assignDiskGroup.dgId}
          dgName={dialog.assignDiskGroup.dgName}
          instances={diskdbInstances}
          stores={stores}
          onSuccess={handleRefresh}
        />
      )}
      <DeployDiskdbDialog
        isOpen={!!dialog.deployDiskdb}
        onClose={closeDialogs}
        nodes={nodes}
        defaultNodeId={dialog.deployDiskdb?.nodeId}
        defaultRpcPort={deployDiskdbDefaults}
        onSuccess={async () => {
          setRememberedDiskdbPorts((prev) => prev.includes(Number(deployDiskdbDefaults)) ? prev : [...prev, Number(deployDiskdbDefaults)]);
          await handleRefresh();
        }}
      />
      {dialog.deployAuxiliary && <DeployServiceDialog key={`${dialog.deployAuxiliary.kind}/${dialog.deployAuxiliary.nodeId}`} {...dialog.deployAuxiliary}
        servers={allServers} stores={stores} diskGroups={nodeDiskGroups[dialog.deployAuxiliary.nodeId]?.diskGroups ?? []}
        onClose={closeDialogs} onSuccess={handleRefresh} />}

      {dialog.compactZones && (
        <ZoneSelectDialog
          isOpen
          onClose={closeDialogs}
          title="Compact Zones"
          description={`Compact zones on disk ${dialog.compactZones.diskId.slice(0, 12)}…`}
          confirmLabel="Compact"
          diskId={dialog.compactZones.diskId}
          zoneCount={dialog.compactZones.zoneCount}
          onConfirm={async (diskId, zones) => {
            await compactDiskdbZones(diskId, zones ?? undefined);
            await handleRefresh();
          }}
        />
      )}
      {dialog.rebuildBitmap && (
        <ZoneSelectDialog
          isOpen
          onClose={closeDialogs}
          title="Rebuild Bitmap"
          description={`Rebuild zone bitmap on disk ${dialog.rebuildBitmap.diskId.slice(0, 12)}…`}
          confirmLabel="Rebuild"
          diskId={dialog.rebuildBitmap.diskId}
          zoneCount={dialog.rebuildBitmap.zoneCount}
          onConfirm={async (diskId, zones) => {
            await rebuildDiskdbZoneBitmap(diskId, zones ?? undefined);
            await handleRefresh();
          }}
        />
      )}

      <ToastContainer />
    </div>
  );
}

export default function App(props: CrowdbConsoleProps = {}) {
  const apiPrefix = props.apiPrefix ?? '/api';
  // The backend has one mode, `node`: anything else means it cannot be used by this console.
  const [polling, setPolling] = useState<BrowserPolling | 'loading' | 'unavailable'>('loading');
  useEffect(() => {
    let active = true;
    fetch(`${apiPrefix}/mode`)
      .then(async (response) => {
        if (!response.ok) throw new Error('Console mode unavailable');
        return response.json();
      })
      .then((body) => {
        if (active) setPolling(body?.mode === 'node' && validPolling(body.polling) ? body.polling : 'unavailable');
      })
      .catch(() => {
        if (active) setPolling('unavailable');
      });
    return () => { active = false; };
  }, [apiPrefix]);
  if (polling === 'loading') return <div className="tw-p-6 tw-text-muted">Loading console…</div>;
  if (polling === 'unavailable') return <div role="alert" className="tw-p-6 tw-text-muted">Console mode unavailable.</div>;

  return (
    <DomainProvider initialDomain={props.initialDomain === Domain.Dataset && props.modules?.dataset === false ? Domain.Cluster : props.initialDomain}>
      <SelectionProvider>
        <ToastProvider>
          <ActivityProvider>
            <CandidateProvider>
            <AppContent {...props} polling={polling} />
            </CandidateProvider>
          </ActivityProvider>
        </ToastProvider>
      </SelectionProvider>
    </DomainProvider>
  );
}
