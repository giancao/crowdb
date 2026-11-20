// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { useEffect, useRef, useState } from 'react';
import { Dialog } from '../Dialog';
import { Select } from '../ui/Input';
import { useToast } from '../../contexts/ToastContext';
import { addReplica } from '../../api';
import { Node } from '../../types';

export interface AddReplicaDialogProps {
  isOpen: boolean;
  onClose: () => void;
  storeId: string;
  groupId: string;
  nodes: Node[];
  usedNodeIds?: Set<number>;
  defaultNodeId?: number;
  onSuccess?: () => void | Promise<void>;
}

/**
 * Dialog for adding a new replica to a group. Only the node is chosen: the
 * replica's id is given by Group 0.
 */
export function AddReplicaDialog({
  isOpen,
  onClose,
  storeId,
  groupId,
  nodes,
  usedNodeIds = new Set(),
  defaultNodeId = 0,
  onSuccess,
}: AddReplicaDialogProps) {
  const [nodeId, setNodeId] = useState<number>(defaultNodeId);
  const [isLoading, setIsLoading] = useState(false);
  const wasOpenRef = useRef(false);
  const { success, error } = useToast();

  const availableNodes = nodes.filter((node) => !usedNodeIds.has(node.id));
  const hasAvailableNodes = availableNodes.length > 0;
  const resolvedDefaultNodeId = defaultNodeId && availableNodes.some((node) => node.id === defaultNodeId)
    ? defaultNodeId
    : (availableNodes[0]?.id || 0);

  useEffect(() => {
    if (isOpen && !wasOpenRef.current) {
      setNodeId(resolvedDefaultNodeId);
    }
    wasOpenRef.current = isOpen;
  }, [isOpen, resolvedDefaultNodeId]);

  useEffect(() => {
    if (!isOpen) return;
    if (nodeId && availableNodes.some((node) => node.id === nodeId)) return;
    setNodeId(resolvedDefaultNodeId);
  }, [isOpen, nodeId, availableNodes, resolvedDefaultNodeId]);

  const handleSubmit = async () => {
    if (!hasAvailableNodes || !nodeId) return;

    setIsLoading(true);
    try {
      // The request returns once the addition has started; the tree and Properties show how it goes on.
      const started = await addReplica(storeId, groupId, { node_id: nodeId });

      // The replica gets its id when the addition begins; only an addition to Group 0 itself names it at once.
      success(started.replica_id == null ? `Add Replica started on node ${nodeId}` : `Add Replica started: replica ${started.replica_id} on node ${nodeId}`);
      setNodeId(resolvedDefaultNodeId);
      onClose();
      await onSuccess?.();
    } catch (err) {
      const message = err instanceof Error ? err.message : 'Failed to add replica';
      error(message);
    } finally {
      setIsLoading(false);
    }
  };

  const handleClose = () => {
    setNodeId(resolvedDefaultNodeId);
    onClose();
  };

  return (
    <Dialog
      isOpen={isOpen}
      onClose={handleClose}
      title="Add Replica"
      description={`Add a new replica to group "${groupId}" in store "${storeId}"`}
      confirmLabel="Add Replica"
      onConfirm={handleSubmit}
      confirmDisabled={!hasAvailableNodes || !nodeId || isLoading}
      confirmLoading={isLoading}
    >
      <div className="tw-space-y-4">
        {nodes.length === 0 ? (
          <div className="tw-text-sm tw-text-muted">
            No nodes available.
          </div>
        ) : (
          <Select
            label="Node"
            value={String(nodeId)}
            onChange={(e) => setNodeId(Number(e.target.value))}
            disabled={!hasAvailableNodes}
          >
            {availableNodes.length === 0 ? (
              <option value="" disabled>No available node</option>
            ) : (
              availableNodes.map((node) => (
                <option key={node.id} value={String(node.id)}>
                  {node.id} ({node.host})
                </option>
              ))
            )}
          </Select>
        )}
        {!hasAvailableNodes && nodes.length > 0 && (
          <div className="tw-text-sm tw-text-muted">
            No available node. Every node already has a replica in this group.
          </div>
        )}
      </div>
    </Dialog>
  );
}
