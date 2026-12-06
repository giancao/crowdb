// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { ReactNode } from 'react';
import { ToastProvider } from '../../contexts/ToastContext';
import { AddRackDialog } from './AddRackDialog';
import { AddStoreDialog } from './AddStoreDialog';
import { AddGroupDialog } from './AddGroupDialog';
import { AddReplicaDialog } from './AddReplicaDialog';
import { DeployDiskdbDialog } from './DeployDiskdbDialog';
import { NodeHealth, ProcState } from '../../types';
import type { Node, CrowdbKVServerView, EnrichedStoreView } from '../../types';
import { diskdbPortDefaultsForNode, minUnusedId } from './defaults';

/**
 * These tests pin down the exact request bodies the SPA must send for the
 * end-to-end flow described in `doc/todo_ui2.md` §5.4. They are the
 * frontend counterpart to the Rust integration tests in
 * `crowdb-console/web/tests/{lifecycle,mgmt,replica}_routes.rs`.
 */

const wrapper = ({ children }: { children: ReactNode }) => (
  <ToastProvider>{children}</ToastProvider>
);

interface CapturedRequest {
  url: string;
  method: string;
  body: any;
}

let captured: CapturedRequest[] = [];
const deploymentDefaults = {
  'paxos-kv': { instance_id: '1', http_port: 19911, rpc_port: 19921 },
  diskdb: { instance_id: '1', rpc_port: 14135, http_port: 13135 },
  diskio: { instance_id: '1', rpc_port: 13010 },
  chunkdb: { instance_id: '1', http_port: 12010, rpc_port: 12110 },
  'chunk-kv': { instance_id: '1', http_port: 15010, rpc_port: 15110 },
  'access-server': { instance_id: '1', http_port: 9092, s3_port: 9091, dataset_port: 9093, health_port: 9094 },
};

/** What the backend offers for a new store, and for a new group of a store. */
let freeIds: { store_id: number; group_id?: number; replica_id?: number } = { store_id: 1 };

function installFetchMock(response: any = {}, status = 200) {
  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString();
    if (url.endsWith('/deployment-defaults')) return new Response(JSON.stringify(deploymentDefaults), { status: 200 });
    // The ids the store and group dialogs offer come from the backend.
    if (url.includes('/api/kv/free-ids')) return new Response(JSON.stringify(freeIds), { status: 200, headers: { 'content-type': 'application/json' } });
    const method = (init?.method || 'GET').toUpperCase();
    const bodyText = typeof init?.body === 'string' ? init.body : '';
    captured.push({
      url,
      method,
      body: bodyText ? JSON.parse(bodyText) : null,
    });
    return new Response(JSON.stringify(response), {
      status,
      headers: { 'content-type': 'application/json' },
    });
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

beforeEach(() => {
  captured = [];
});

afterEach(() => {
  vi.unstubAllGlobals();
});

const mockNodes: Node[] = [
  { id: 1, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
  { id: 2, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
];
const mockServers: CrowdbKVServerView[] = [
  {
    id: 'n1-kv',
    node_id: 1,
    rack_id: 1,
    host: '127.0.0.1',
    process: {
      mgmt_url: 'http://127.0.0.1:19910',
      rpc_url: 'http://127.0.0.1:19920',
      state: ProcState.Running,
      health: NodeHealth.Up,
      last_seen_ms: Date.now(),
    },
    rest_port: 19910,
    rpc_port: 19920,
  },
];
const mockStores: EnrichedStoreView[] = [
  { store_id: '7', nodes: [1, 2], groups: [] },
];

describe('Add Rack dialog', () => {
  it('POSTs { id, name? } to /api/racks', async () => {
    installFetchMock({ id: 1, name: 'Rack 1', nodes: [] });
    render(<AddRackDialog isOpen onClose={() => {}} />, { wrapper });

    fireEvent.change(screen.getByLabelText('Rack ID'), { target: { value: '1' } });
    fireEvent.change(screen.getByLabelText('Name (optional)'), { target: { value: 'Rack 1' } });
    fireEvent.click(screen.getByRole('button', { name: /create rack/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0]).toMatchObject({
      url: '/api/racks',
      method: 'POST',
      body: { id: 1, name: 'Rack 1' },
    });
  });

  it('auto-fills the next rack id from existing racks', () => {
    render(
      <AddRackDialog isOpen onClose={() => {}} existingRackIds={['rack1', 'rack2']} />,
      { wrapper },
    );

    expect((screen.getByLabelText('Rack ID') as HTMLInputElement).value).toBe('3');
  });
});

describe('diskdbPortDefaultsForNode', () => {
  it('uses node offsets zero, one and two', () => {
    expect([1, 2, 3].map(id => diskdbPortDefaultsForNode([], id))).toEqual(['14135', '14136', '14137']);
  });
  it('skips active RPC endpoints and remembered ports', () => {
    expect(diskdbPortDefaultsForNode([{ rpc_endpoint: 'http://127.0.0.1:14135' }], 1)).toBe('14136');
    expect(diskdbPortDefaultsForNode([], 1, undefined, [14135, 14136])).toBe('14137');
  });
  it('does not reserve imaginary main or HTTP listeners adjacent to RPC', () => {
    expect(diskdbPortDefaultsForNode([{ rpc_endpoint: 'http://127.0.0.1:14137' }], 1)).toBe('14135');
  });
});

describe('minUnusedId', () => {
  it('returns min when no ids exist', () => {
    expect(minUnusedId([], 1)).toBe('1');
  });

  it('returns min when ids do not conflict', () => {
    expect(minUnusedId([5, 6, 7], 1)).toBe('1');
  });

  it('fills the first gap', () => {
    expect(minUnusedId([1, 3, 4], 1)).toBe('2');
  });

  it('returns max+1 when no gaps exist', () => {
    expect(minUnusedId([1, 2, 3], 1)).toBe('4');
  });

  it('ignores non-numeric ids', () => {
    expect(minUnusedId(['abc', '1', '3'], 1)).toBe('2');
  });
});

describe('Add Store dialog', () => {
  it('offers the store id the backend gives and submits it as it is', async () => {
    freeIds = { store_id: 5 };
    installFetchMock({ store_id: 5 }, 201);
    render(<AddStoreDialog isOpen onClose={() => {}} nodes={mockNodes} servers={mockServers} defaultStoreId="2" defaultNodeIds={[1]} />, { wrapper });

    // The id the tree suggests gives way to the one the backend offers.
    await waitFor(() => expect(screen.getByLabelText('KV Store ID (numeric)')).toHaveValue('5'));
    fireEvent.click(screen.getByRole('button', { name: /create kv store/i }));
    await waitFor(() => expect(captured.some(request => request.method === 'POST')).toBe(true));
    expect(captured.find(request => request.method === 'POST')?.body).toEqual({ store_id: 5, nodes: [1] });
    freeIds = { store_id: 1 };
  });

  it('POSTs numeric store_id + nodes', async () => {
    installFetchMock({ store_id: 7 }, 201);
    render(<AddStoreDialog isOpen onClose={() => {}} nodes={mockNodes} servers={mockServers} />, { wrapper });

    fireEvent.change(screen.getByLabelText('KV Store ID (numeric)'), { target: { value: '7' } });
    // Tick n1.
    fireEvent.click(screen.getByLabelText(/^1\b/));
    fireEvent.click(screen.getByRole('button', { name: /create kv store/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0]).toMatchObject({
      url: '/api/stores',
      method: 'POST',
      body: { store_id: 7, nodes: [1] },
    });
  });

  it('keeps the Create button disabled until id is numeric and a deployed CrowDB Storage node is picked', () => {
    render(<AddStoreDialog isOpen onClose={() => {}} nodes={mockNodes} servers={mockServers} />, { wrapper });
    const btn = screen.getByRole('button', { name: /create kv store/i });
    expect(btn).toBeDisabled();

    fireEvent.change(screen.getByLabelText('KV Store ID (numeric)'), { target: { value: 'abc' } });
    fireEvent.click(screen.getByLabelText(/^1\b/));
    expect(btn).toBeDisabled(); // store_id not numeric

    fireEvent.change(screen.getByLabelText('KV Store ID (numeric)'), { target: { value: '7' } });
    expect(btn).toBeEnabled();
  });

  it('can submit with prefilled store defaults', async () => {
    installFetchMock({ store_id: 9 }, 201);
    render(
      <AddStoreDialog
        isOpen
        onClose={() => {}}
        nodes={mockNodes}
        servers={mockServers}
        defaultStoreId="9"
        defaultNodeIds={[1]}
      />,
      { wrapper },
    );

    fireEvent.click(screen.getByRole('button', { name: /create kv store/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0].body).toEqual({ store_id: 9, nodes: [1] });
  });

  it('only lists nodes that already run CrowDB Storage', () => {
    render(<AddStoreDialog isOpen onClose={() => {}} nodes={mockNodes} servers={mockServers} />, { wrapper });

    expect(screen.getByLabelText(/^1\b/)).toBeInTheDocument();
    expect(screen.queryByLabelText(/^n2/)).toBeNull();
  });

  it('excludes configured but unavailable CrowDB Storage nodes', () => {
    const unavailableServers: CrowdbKVServerView[] = [
      ...mockServers,
      {
        id: 'n2-kv',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Stopped,
          health: NodeHealth.Down,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
    ];

    render(<AddStoreDialog isOpen onClose={() => {}} nodes={mockNodes} servers={unavailableServers} />, { wrapper });

    expect(screen.getByLabelText(/^1\b/)).toBeInTheDocument();
    expect(screen.queryByLabelText(/^n2/)).toBeNull();
  });
});

describe('Add Group dialog', () => {
  it('POSTs CreateGroupBody to /api/stores/:sid/groups', async () => {
    installFetchMock({ group_id: 80 }, 201);
    const bothServers: CrowdbKVServerView[] = [
      ...mockServers,
      {
        id: 'PKV-n2',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
    ];
    render(
      <AddGroupDialog isOpen onClose={() => {}} storeId="7" stores={mockStores} nodes={mockNodes} servers={bothServers} />,
      { wrapper },
    );

    fireEvent.change(screen.getByLabelText('Group ID (numeric)'), { target: { value: '80' } });
    fireEvent.change(screen.getByLabelText('Starting Replica ID (numeric)'), {
      target: { value: '800' },
    });
    expect(screen.getByLabelText(/^1\b/) as HTMLInputElement).toBeChecked();
    expect(screen.getByLabelText(/^2\b/) as HTMLInputElement).toBeChecked();
    fireEvent.click(screen.getByRole('button', { name: /create group/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0]).toMatchObject({
      url: '/api/stores/7/groups',
      method: 'POST',
      body: { group_id: 80, replica_id: 800, nodes: [1, 2] },
    });
  });

  it('offers the ids the backend gives for the store, keeps what was typed, and offers again when an id is taken', async () => {
    freeIds = { store_id: 9, group_id: 3, replica_id: 12 };
    installFetchMock({ error: 'group 7/3 already exists' }, 409);
    render(
      <AddGroupDialog isOpen onClose={() => {}} storeId="7" stores={mockStores} nodes={mockNodes} servers={mockServers}
        defaultGroupId="2" defaultReplicaId="2" defaultNodeIds={[1]} />,
      { wrapper },
    );
    const group = screen.getByLabelText('Group ID (numeric)');
    const replica = screen.getByLabelText('Starting Replica ID (numeric)');
    await waitFor(() => expect(group).toHaveValue('3'));
    expect(replica).toHaveValue('12');

    // What the operator typed is submitted. Another console took group 3 meanwhile: the request is
    // refused, and the dialog offers the ids that are free now.
    fireEvent.change(replica, { target: { value: '40' } });
    freeIds = { store_id: 9, group_id: 4, replica_id: 13 };
    fireEvent.click(screen.getByRole('button', { name: /create group/i }));
    await waitFor(() => expect(captured.some(request => request.method === 'POST')).toBe(true));
    expect(captured.find(request => request.method === 'POST')?.body).toEqual({ group_id: 3, replica_id: 40, nodes: [1] });
    await waitFor(() => expect(group).toHaveValue('4'));
    expect(replica).toHaveValue('13');
    freeIds = { store_id: 1 };
  });

  it('can submit with prefilled group defaults', async () => {
    installFetchMock({ group_id: 81 }, 201);
    render(
      <AddGroupDialog
        isOpen
        onClose={() => {}}
        storeId="7"
        stores={mockStores}
        nodes={mockNodes}
        servers={mockServers}
        defaultGroupId="81"
        defaultReplicaId="801"
        defaultNodeIds={[1]}
      />,
      { wrapper },
    );

    fireEvent.click(screen.getByRole('button', { name: /create group/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0].body).toEqual({ group_id: 81, replica_id: 801, nodes: [1] });
  });

  it('defaults to all active store nodes when the selected store already has active nodes', () => {
    const bothServers: CrowdbKVServerView[] = [
      ...mockServers,
      {
        id: 'PKV-n2',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
    ];

    render(
      <AddGroupDialog isOpen onClose={() => {}} storeId="7" stores={mockStores} nodes={mockNodes} servers={bothServers} />,
      { wrapper },
    );

    expect(screen.getByLabelText(/^1\b/) as HTMLInputElement).toBeChecked();
    expect(screen.getByLabelText(/^2\b/) as HTMLInputElement).toBeChecked();
  });

  it('defaults to the first three active nodes when the selected store has no active nodes yet', () => {
    const fourNodes: Node[] = [
      { id: 1, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
      { id: 2, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
      { id: 3, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
      { id: 4, rack_id: 1, host: '127.0.0.1', ssh: { type: 'KeyDefault', user: '' } },
    ];
    const fourServers: CrowdbKVServerView[] = [
      {
        id: 'PKV-n1',
        node_id: 1,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:19910',
          rpc_url: 'http://127.0.0.1:19920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 19910,
        rpc_port: 19920,
      },
      {
        id: 'PKV-n2',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
      {
        id: 'PKV-n3',
        node_id: 3,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:39910',
          rpc_url: 'http://127.0.0.1:39920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 39910,
        rpc_port: 39920,
      },
      {
        id: 'PKV-n4',
        node_id: 4,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:49910',
          rpc_url: 'http://127.0.0.1:49920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 49910,
        rpc_port: 49920,
      },
    ];

    render(
      <AddGroupDialog
        isOpen
        onClose={() => {}}
        storeId="9"
        stores={[{ store_id: '9', nodes: [], groups: [] }]}
        nodes={fourNodes}
        servers={fourServers}
      />,
      { wrapper },
    );

    expect(screen.getByLabelText(/^1\b/) as HTMLInputElement).toBeChecked();
    expect(screen.getByLabelText(/^2\b/) as HTMLInputElement).toBeChecked();
    expect(screen.getByLabelText(/^3\b/) as HTMLInputElement).toBeChecked();
    expect(screen.getByLabelText(/^4\b/) as HTMLInputElement).not.toBeChecked();
  });

  it('filters selectable nodes to the selected store owners', () => {
    const bothServers: CrowdbKVServerView[] = [
      ...mockServers,
      {
        id: 'PKV-n2',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Running,
          health: NodeHealth.Up,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
    ];

    render(
      <AddGroupDialog
        isOpen
        onClose={() => {}}
        stores={[{ store_id: '7', nodes: [1], groups: [] }, { store_id: '8', nodes: [2], groups: [] }]}
        nodes={mockNodes}
        servers={bothServers}
      />,
      { wrapper },
    );

    expect(screen.getByLabelText(/^1\b/)).toBeInTheDocument();
    expect(screen.getByLabelText(/^2\b/)).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText('KV Store'), { target: { value: '8' } });
    expect(screen.getByLabelText(/^2\b/)).toBeInTheDocument();
    expect(screen.getByLabelText(/^1\b/)).toBeInTheDocument();
  });

  it('excludes unavailable store owners', () => {
    const allStores: EnrichedStoreView[] = [{ store_id: '7', nodes: [1, 2], groups: [] }];
    const unavailableN2: CrowdbKVServerView[] = [
      ...mockServers,
      {
        id: 'PKV-n2',
        node_id: 2,
        rack_id: 1,
        host: '127.0.0.1',
        process: {
          mgmt_url: 'http://127.0.0.1:29910',
          rpc_url: 'http://127.0.0.1:29920',
          state: ProcState.Stopped,
          health: NodeHealth.Down,
          last_seen_ms: Date.now(),
        },
        rest_port: 29910,
        rpc_port: 29920,
      },
    ];

    render(
      <AddGroupDialog isOpen onClose={() => {}} stores={allStores} nodes={mockNodes} servers={unavailableN2} />,
      { wrapper },
    );

    expect(screen.getByLabelText(/^1\b/)).toBeInTheDocument();
    expect(screen.queryByLabelText(/^n2/)).toBeNull();
  });
});

describe('Add Replica dialog', () => {
  it('offers no replica id field, POSTs only { node_id } and closes when the addition has started', async () => {
    installFetchMock({ operation_id: 3, node_id: 2 }, 202);
    const onClose = vi.fn();
    render(
      <AddReplicaDialog
        isOpen
        onClose={onClose}
        storeId="7"
        groupId="70"
        nodes={mockNodes}
      />,
      { wrapper },
    );

    // Group 0 gives the replica its id: the dialog does not ask for one.
    expect(screen.queryByLabelText(/Replica ID/)).toBeNull();
    fireEvent.change(screen.getByLabelText('Node'), { target: { value: '2' } });
    fireEvent.click(screen.getByRole('button', { name: /add replica/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0]).toMatchObject({
      url: '/api/stores/7/groups/70/replicas',
      method: 'POST',
    });
    expect(captured[0].body).toEqual({ node_id: 2 });
    // The dialog does not wait for the replica to catch up.
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
  });

  it('can submit with the prefilled node default', async () => {
    installFetchMock({ operation_id: 4, node_id: 1 }, 202);
    render(
      <AddReplicaDialog
        isOpen
        onClose={() => {}}
        storeId="7"
        groupId="70"
        nodes={mockNodes}
        defaultNodeId={1}
      />,
      { wrapper },
    );

    fireEvent.click(screen.getByRole('button', { name: /add replica/i }));

    await waitFor(() => expect(captured.length).toBe(1));
    expect(captured[0].body).toEqual({ node_id: 1 });
  });
});

describe('end-to-end create flow', () => {
  /**
   * Drives the documented flow in `doc/todo_ui2.md` §5.4 entirely through
   * the dialogs and asserts the resulting HTTP transcript matches the
   * backend's normative contract (`mgmt_routes.rs`, `replica_routes.rs`).
   */
  it('rack → store → group → replica posts the right bodies', async () => {
    installFetchMock({}, 201);

    // Rack.
    const rack = render(<AddRackDialog isOpen onClose={() => {}} />, { wrapper });
    fireEvent.change(screen.getByLabelText('Rack ID'), { target: { value: '1' } });
    fireEvent.click(screen.getByRole('button', { name: /create rack/i }));
    await waitFor(() => expect(captured.length).toBe(1));
    rack.unmount();

    // Store.
    const store = render(
      <AddStoreDialog isOpen onClose={() => {}} nodes={[mockNodes[0]]} servers={mockServers} />,
      { wrapper },
    );
    fireEvent.change(screen.getByLabelText('KV Store ID (numeric)'), { target: { value: '7' } });
    fireEvent.click(screen.getByLabelText(/^1\b/));
    fireEvent.click(screen.getByRole('button', { name: /create kv store/i }));
    await waitFor(() => expect(captured.length).toBe(2));
    store.unmount();

    // Group.
    const group = render(
      <AddGroupDialog isOpen onClose={() => {}} storeId="7" stores={mockStores} nodes={[mockNodes[0]]} servers={mockServers} />,
      { wrapper },
    );
    fireEvent.change(screen.getByLabelText('Group ID (numeric)'), { target: { value: '80' } });
    fireEvent.change(screen.getByLabelText('Starting Replica ID (numeric)'), {
      target: { value: '800' },
    });
    expect(screen.getByLabelText(/^1\b/) as HTMLInputElement).toBeChecked();
    fireEvent.click(screen.getByRole('button', { name: /create group/i }));
    await waitFor(() => expect(captured.length).toBe(3));
    group.unmount();

    // Replica.
    const replica = render(
      <AddReplicaDialog
        isOpen
        onClose={() => {}}
        storeId="7"
        groupId="70"
        nodes={mockNodes}
      />,
      { wrapper },
    );
    fireEvent.change(screen.getByLabelText('Node'), { target: { value: '2' } });
    fireEvent.click(screen.getByRole('button', { name: /add replica/i }));
    await waitFor(() => expect(captured.length).toBe(4));
    replica.unmount();

    expect(captured.map((r) => `${r.method} ${r.url}`)).toEqual([
      'POST /api/racks',
      'POST /api/stores',
      'POST /api/stores/7/groups',
      'POST /api/stores/7/groups/70/replicas',
    ]);
    expect(captured[1].body).toEqual({
      store_id: 7,
      nodes: [1],
    });
    expect(captured[2].body).toEqual({ group_id: 80, replica_id: 800, nodes: [1] });
    expect(captured[3].body).toEqual({ node_id: 2 });
  });
});


describe('Deploy DiskDB independent listeners', () => {
  it('submits HTTP and the exact RPC port returned by the server', async () => {
    installFetchMock({ node_id: 1, endpoint: 'http://127.0.0.1:14135', pid: 1 });
    render(<DeployDiskdbDialog isOpen nodes={[{ id: 1 }]} onClose={() => {}} />, { wrapper });
    await waitFor(() => expect(screen.getByLabelText('RPC Port (crowdb-rpc)')).toHaveValue('14135'));
    expect(screen.getByLabelText('HTTP Port (management)')).toHaveValue('13135');
    fireEvent.change(screen.getByLabelText('HTTP Port (management)'), { target: { value: '14135' } });
    expect(screen.getByRole('button', { name: /^Deploy$/ })).toBeDisabled();
    fireEvent.change(screen.getByLabelText('HTTP Port (management)'), { target: { value: '13135' } });
    fireEvent.click(screen.getByRole('button', { name: /^Deploy$/ }));
    await waitFor(() => expect(captured).toHaveLength(1));
    expect(captured[0]).toMatchObject({ url: '/api/nodes/1/diskdb/deploy', body: { rpc_port: 14135, http_port: 13135 } });
  });
});
