// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { useState, type ReactNode } from 'react';
import { Dialog } from '../components/Dialog';
import type { DiskGroupEntry } from '../types';
import { FileDiskForm } from './FileDiskForm';
import { DeviceDiskForm } from './DeviceDiskForm';
import type { DiskObservation, FilePreparation, SuppliedOperation } from './types';

export type DiskSource = 'File' | 'Device';
export type RenderDiskForm = (controls: {
  submit: () => Promise<void>;
  confirmLabel: string;
  busy: boolean;
  disabled: boolean;
  sealed: boolean;
}, fields: ReactNode) => ReactNode;

interface Props {
  nodeId: number;
  groups: DiskGroupEntry[];
  groupId?: number;
  available: number | null;
  disks: DiskObservation[];
  deviceReady: boolean;
  initialSource: DiskSource;
  onClose: () => void;
  onFileAccepted: (operation: FilePreparation) => void;
  onDeviceAccepted: (operation: SuppliedOperation) => void;
}

export function AddDiskDialog(props: Props) {
  const [source, setSource] = useState(props.initialSource);
  const { nodeId, groups, groupId, available, disks, deviceReady, onClose } = props;
  const renderForm: RenderDiskForm = (controls, fields) => (
    <Dialog isOpen title="Add Disk" description={`Node ${nodeId}`} onClose={onClose}
      onConfirm={controls.submit} confirmLabel={controls.confirmLabel}
      confirmLoading={controls.busy} confirmDisabled={controls.disabled}>
      <fieldset disabled={controls.sealed} className="tw-mb-4 tw-flex tw-gap-4">
        <legend>Source</legend>
        {(['File', 'Device'] as const).map(option => <label key={option}>
          <input type="radio" name="disk-source" checked={source === option}
            disabled={option === 'Device' && !deviceReady} onChange={() => setSource(option)} /> {option}
        </label>)}
      </fieldset>
      {fields}
    </Dialog>
  );
  return source === 'File'
    ? <FileDiskForm {...{ nodeId, groups, groupId, available, onClose, renderForm }} onAccepted={props.onFileAccepted} />
    : <DeviceDiskForm {...{ nodeId, groups, groupId, disks, onClose, renderForm }} onAccepted={props.onDeviceAccepted} />;
}
