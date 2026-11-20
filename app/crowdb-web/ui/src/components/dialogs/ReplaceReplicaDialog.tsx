// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { useEffect, useRef, useState } from 'react';
import { AlertTriangle } from 'lucide-react';
import { Dialog } from '../Dialog';
import { replaceReplica } from '../../api';

export interface ReplaceReplicaDialogProps {
  isOpen: boolean;
  onClose: () => void;
  storeId: string;
  groupId: string;
  replicaId: string;
  nodeId?: string;
  /**
   * Reports whether the replacement started and refreshes; `started` is what a
   * request that was accepted is reported as. The dialog sends nothing before
   * it is confirmed.
   */
  runMutation: (action: string, target: string, operation: () => Promise<unknown>, started?: string) => Promise<void>;
}

/** Confirms the replacement of a replica whose journal its node found damaged. */
export function ReplaceReplicaDialog({ isOpen, onClose, storeId, groupId, replicaId, nodeId, runMutation }: ReplaceReplicaDialogProps) {
  const [busy, setBusy] = useState(false);
  // The dialog can be dismissed before the request returns; its return must not close a later dialog.
  const open = useRef(true);
  useEffect(() => { open.current = true; return () => { open.current = false; }; }, []);
  const node = nodeId ? `Node ${nodeId}` : 'its node';
  const confirm = async () => {
    setBusy(true);
    try {
      // The request returns once the replacement has started; the tree and Properties show how it goes on.
      await runMutation('Replace Damaged Replica', `${storeId}/${groupId}/${replicaId}`, () => replaceReplica(storeId, groupId, replicaId), 'Replacement started');
    } finally {
      if (open.current) {
        setBusy(false);
        onClose();
      }
    }
  };
  return (
    <Dialog
      isOpen={isOpen}
      onClose={onClose}
      title={`Replace damaged replica ${replicaId}?`}
      description={`Replica ${replicaId} of group ${groupId} in store ${storeId} lost part of its journal on ${node} and does not vote.`}
      confirmLabel="Replace Replica"
      onConfirm={confirm}
      confirmLoading={busy}
    >
      <ol className="tw-list-decimal tw-pl-5 tw-text-xs tw-space-y-1">
        <li>Replica {replicaId} is removed from the group.</li>
        <li>A new replica with a new id is added on {node}. It votes after it has caught up.</li>
      </ol>
      <div className="tw-flex tw-items-start tw-gap-2 tw-p-3 tw-rounded-md tw-bg-amber-500/10 tw-border tw-border-amber-500/30 tw-text-amber-600 dark:tw-text-amber-400" role="status">
        <AlertTriangle className="tw-h-4 tw-w-4 tw-flex-shrink-0 tw-mt-0.5" aria-hidden="true" />
        <div className="tw-text-xs">
          The damaged journal is kept on the node, renamed. The other replicas must have a leader. If the second step fails, use Add Replica on {node} to finish.
        </div>
      </div>
    </Dialog>
  );
}
