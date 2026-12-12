// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { useEffect, useState } from 'react';
import { PendingServerRemoval, previewServerRemoval, removeServer, type RemovalTarget } from '../../api';
import type { GroupView } from '../../types';
import { Dialog } from '../Dialog';

interface Props {
  nodeId: number;
  label: string;
  groups: readonly GroupView[];
  onClose: () => void;
  onDeleted: () => void;
}

export function DeleteKvServerDialog({ nodeId, label, groups, onClose, onDeleted }: Props) {
  const [targets, setTargets] = useState<RemovalTarget[]>();
  const [error, setError] = useState('');
  const [pending, setPending] = useState<PendingServerRemoval>();
  const [busy, setBusy] = useState(false);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    previewServerRemoval(nodeId, { signal: controller.signal }).then(rows => {
      if (!controller.signal.aborted) setTargets(rows);
    }).catch(cause => {
      if (!controller.signal.aborted) setError(String(cause));
    });
    return () => controller.abort();
  }, [nodeId, revision]);

  async function submit() {
    if (!targets || busy) return;
    setBusy(true);
    try {
      await removeServer(nodeId);
      onDeleted();
    } catch (cause) {
      if (cause instanceof PendingServerRemoval) setPending(cause);
      else setError(cause instanceof Error ? cause.message : String(cause));
      setTargets(undefined);
      if (cause instanceof PendingServerRemoval) setRevision(value => value + 1);
    } finally { setBusy(false); }
  }

  return <Dialog isOpen title={`Delete ${label}`} description={`Node ${nodeId}`} destructive
    onClose={onClose} onConfirm={submit} confirmLabel={`Delete ${label}`} confirmDisabled={!targets || busy} confirmLoading={busy}>
    <p>The node deletes each replica from its group before stopping the KV server. The KV data directory is retained.</p>
    {error && <p role="alert">{error} <button type="button" onClick={() => { setError(''); setRevision(value => value + 1); }}>Refresh preview</button></p>}
    {!error && !targets && <p role="status">Checking Group 0 membership…</p>}
    {targets && (targets.length === 0 ? <p>No replicas on this node.</p> :
      <table><thead><tr><th>Store</th><th>Group</th><th>Replica</th><th>Members after removal</th></tr></thead>
        <tbody>{targets.map(row => <tr key={`${row.store_id}/${row.group_id}/${row.replica_id}`}>
          <td>{row.store_id}</td><td>{row.group_id}</td><td>{row.replica_id}</td><td>{row.remaining_members}</td>
        </tr>)}</tbody></table>)}
    {pending && <p role="status">{pending.message}</p>}
    {(pending || busy) && <ul aria-label="Replica removal progress">{(pending?.replicas ?? targets ?? []).map(row => {
      const observed = groups.find(group => String(group.store_id) === String(row.store_id)
        && String(group.group_id) === String(row.group_id))?.change;
      const recorded = 'progress' in row ? row.progress : undefined;
      const live = observed?.kind === 'remove_replica' && String(observed.replica_id) === String(row.replica_id)
        && (recorded ? observed.id === recorded.operation_id : ['submitted', 'running'].includes(observed.state))
        ? observed : undefined;
      return <li key={`${row.store_id}/${row.group_id}/${row.replica_id}`}>Store {row.store_id} / Group {row.group_id} / Replica {row.replica_id}
        {' · '}{live?.step ?? recorded?.step ?? 'Awaiting observation'} {live?.waiting ?? recorded?.waiting}</li>;
    })}</ul>}
  </Dialog>;
}
