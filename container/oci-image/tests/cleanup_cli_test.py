# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.
"""Default cleanup preserves running clusters and reclaims unused Docker resources."""

import contextlib
import fcntl
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, call, patch

OCI = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(OCI))


def entrypoint(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), OCI / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cleanup = entrypoint('clean')
clean_test_disks = entrypoint('clean-test-disks')
clean_tmp = clean_test_disks.clean_tmp


class CleanupCliTest(unittest.TestCase):
    def setUp(self):
        self.docker = MagicMock()
        self.records = [dict(cluster=name, runtime=dict(daemon='owned')) for name in ('first', 'second')]
        self.hosts = [dict(cluster='host', name='crowdb-host-host', options=dict(runtime='containerd'))]
        self.patches = [patch.object(cleanup, 'Docker', return_value=self.docker),
                        patch.object(cleanup, 'selected', return_value=self.records),
                        patch.object(cleanup, 'check_daemon'), patch.object(cleanup, 'clean'),
                        patch.object(cleanup, 'selected_records', return_value=self.hosts),
                        patch.object(cleanup, 'image_garbage'), patch.object(cleanup, 'load'),
                        patch.object(cleanup, 'HostRuntime'), patch.object(cleanup, 'HostDataCleanup'),
                        patch.object(cleanup, 'clean_host'), patch.object(cleanup, 'require_owned'),
                        patch.object(cleanup.shutil, 'which', return_value='/docker'),
                        patch.object(cleanup, 'check_data_users'), patch.object(cleanup, 'collect')]
        (self.factory, self.select, self.check, self.clean, self.select_hosts, self.garbage,
         self.load, self.runtime, self.data, self.clean_host, self.require, self.which, self.users,
         self.collect) = [
            item.start() for item in self.patches]
        self.runtime.return_value.named.return_value = None
        self.addCleanup(lambda: [item.stop() for item in reversed(self.patches)])

    def test_bare_clean_selects_all_and_deletes_data_before_image_garbage(self):
        cleanup.main([])
        self.select.assert_called_once_with(None, True, cleanup.RECORDS)
        self.assertEqual(self.clean.call_args_list,
                         [call(self.docker, record, True, cleanup.RECORDS, stop_running=False)
                          for record in self.records])
        self.clean_host.assert_called_once_with(self.hosts[0], stop_running=False)
        self.data.return_value.remove.assert_called_once_with()
        self.collect.assert_called_once_with(self.docker, [], [], delete_data=True,
                                             runtime=self.docker.identity.return_value)
        self.garbage.assert_called_once_with(self.docker, cleanup.RECORDS,
                                             runtime=self.docker.identity.return_value, include_tagged=True)

    def test_explicit_cluster_and_keep_data(self):
        self.load.return_value = self.records[0]
        self.select_hosts.return_value = []
        cleanup.main(['--cluster', 'first', '--keep-data'])
        self.select.assert_not_called()
        self.load.assert_called_once_with('first', cleanup.RECORDS)
        self.select_hosts.assert_called_once_with('first', cleanup.RECORDS.parents[1])
        self.clean.assert_called_once_with(self.docker, self.records[0], False, cleanup.RECORDS,
                                           stop_running=True)
        self.data.assert_not_called()
        self.collect.assert_not_called()
        self.garbage.assert_called_once_with(self.docker, cleanup.RECORDS,
                                             runtime=self.docker.identity.return_value, include_tagged=False)

    def test_images_only_preview_never_cleans_clusters_or_other_resources(self):
        cleanup.main(['--images-only', '--dry-run'])
        self.garbage.assert_called_once_with(self.docker, cleanup.RECORDS,
                                             include_tagged=True, dry_run=True)
        self.select.assert_not_called()
        self.clean.assert_not_called()
        self.clean_host.assert_not_called()
        self.collect.assert_not_called()

    def test_explicit_all_and_delete_data(self):
        cleanup.main(['--all', '--delete-data'])
        self.select.assert_called_once_with(None, True, cleanup.RECORDS)
        self.assertEqual(self.clean.call_args_list,
                         [call(self.docker, record, True, cleanup.RECORDS, stop_running=True)
                          for record in self.records])

    def test_empty_inventory_still_checks_image_garbage(self):
        self.select.return_value = []
        self.select_hosts.return_value = []
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            cleanup.main([])
        self.assertIn('No recorded CROWDB clusters', output.getvalue())
        self.clean.assert_not_called()
        self.check.assert_not_called()
        self.garbage.assert_called_once_with(self.docker, cleanup.RECORDS,
                                             runtime=self.docker.identity.return_value, include_tagged=True)

    def test_containerd_only_cleanup_needs_no_docker_daemon(self):
        self.select.return_value = []
        cleanup.main([])
        self.factory.assert_not_called()
        self.garbage.assert_not_called()
        self.clean_host.assert_called_once_with(self.hosts[0], stop_running=False)
        self.data.return_value.remove.assert_called_once_with()

    def test_host_keep_data_preserves_restart_receipts(self):
        self.load.return_value = None
        cleanup.main(['--cluster', 'host', '--keep-data'])
        self.clean_host.assert_called_once_with(self.hosts[0], stop_running=True)
        self.data.assert_not_called()

    def test_host_docker_endpoint_does_not_trigger_image_cleanup_on_current_docker_context(self):
        self.select.return_value = []
        self.hosts[0]['options']['runtime'] = 'docker'
        cleanup.main([])
        self.factory.assert_not_called()
        self.clean_host.assert_called_once_with(self.hosts[0], stop_running=False)
        self.garbage.assert_not_called()

    def test_missing_explicit_cluster_is_an_error_before_runtime_access(self):
        self.load.return_value = None
        self.select_hosts.return_value = []
        with self.assertRaisesRegex(ValueError, "cluster 'missing' has no ownership receipt"):
            cleanup.main(['--cluster', 'missing'])
        self.factory.assert_not_called()
        self.runtime.assert_not_called()

    def test_default_retains_running_cluster_and_all_its_resources(self):
        self.docker.owned.side_effect = [[dict(State=dict(Running=True))], []]
        self.select_hosts.return_value = []
        cleanup.main([])
        self.clean.assert_called_once_with(self.docker, self.records[1], True, cleanup.RECORDS,
                                           stop_running=False)
        self.collect.assert_called_once_with(self.docker, self.records[:1], [], delete_data=True,
                                             runtime=self.docker.identity.return_value)

    def test_default_retains_running_host_data_without_planning_deletion(self):
        self.runtime.return_value.named.return_value = dict(State=dict(Running=True))
        cleanup.main([])
        self.clean_host.assert_not_called()
        self.data.assert_not_called()
        self.users.assert_not_called()
        self.collect.assert_called_once_with(self.docker, [], self.hosts, delete_data=True,
                                             runtime=self.docker.identity.return_value)

    def test_default_keep_data_protects_receipts_from_global_collection(self):
        cleanup.main(['--keep-data'])
        self.data.assert_not_called()
        self.collect.assert_called_once_with(self.docker, self.records, self.hosts, delete_data=False,
                                             runtime=self.docker.identity.return_value)

    def test_all_runtime_identities_are_checked_before_cleanup(self):
        self.check.side_effect = [None, ValueError('changed daemon')]
        with self.assertRaisesRegex(ValueError, 'changed daemon'):
            cleanup.main([])
        self.clean.assert_not_called()
        self.garbage.assert_not_called()

    def test_host_data_validation_fails_before_any_cluster_effects(self):
        self.data.side_effect = ValueError('changed data directory')
        with self.assertRaisesRegex(ValueError, 'changed data directory'):
            cleanup.main([])
        self.clean.assert_not_called()
        self.clean_host.assert_not_called()
        self.garbage.assert_not_called()

    def test_data_and_scope_options_reject_conflicts_before_runtime_access(self):
        cases = [['--all', '--cluster', 'first'], ['--keep-data', '--delete-data']]
        for argv in cases:
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                cleanup.main(argv)
        self.factory.assert_not_called()


class CleanTestDisksTest(unittest.TestCase):
    def make_disk(self, root, key, complete=True):
        run = root / ('run-' + key * 32)
        disk = run / ('crowdb-e2e-' + key * 32) / 'nodes/node0/data/disk-10001.dat'
        disk.parent.mkdir(parents=True)
        disk.write_bytes(b'test disk')
        (run / 'identity.json').write_text(json.dumps({'layer': 's3'}))
        if complete:
            timing = {'status': 'failed'}
            (run / 'results.json').write_text(json.dumps({'timings': timing, 'cases': []}))
            (run / 'timing.json').write_text(json.dumps(timing))
        return disk

    def test_discovers_completed_runs_in_crowdb_scratch_directories_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            direct = self.make_disk(root / 'crowdb-direct', 'a')
            artifacts = self.make_disk(root / 'crowdb-nested/artifacts', 'b')
            archived = self.make_disk(root / 'crowdb-archived/artifacts/expired-1', 'c')
            self.make_disk(root / 'crowdb-incomplete/artifacts', 'd', complete=False)
            self.make_disk(root / 'foreign/artifacts', 'e')
            (root / 'crowdb-link').symlink_to(root / 'foreign', target_is_directory=True)
            (root / 'crowdb-nested/linked').symlink_to(root / 'foreign/artifacts', target_is_directory=True)
            runs = clean_test_disks.completed_runs(clean_test_disks.temporary_runs((root, root)), automatic=True)
            self.assertCountEqual(runs, [disk.parents[4] for disk in (direct, artifacts, archived)])

    def test_only_generated_disks_in_completed_unmounted_runs_are_removed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            disk = self.make_disk(root, 'a')
            incomplete = self.make_disk(root, 'b', complete=False)
            mounted = self.make_disk(root, 'c')
            report = root / ('run-' + 'a' * 32) / 'results.json'
            log = disk.with_name('server.log')
            log.write_text('diagnostics')
            symlink = disk.with_name('disk-10002.dat')
            symlink.symlink_to(incomplete)
            with (patch.object(clean_test_disks, 'Docker'),
                  patch.object(clean_test_disks, 'docker_bind_sources', return_value={mounted.parent}),
                  patch.object(clean_test_disks, 'mount_paths', return_value=set()),
                  contextlib.redirect_stdout(io.StringIO()) as output):
                clean_test_disks.main(['--dry-run', str(root)])
                self.assertTrue(disk.is_file())
                self.assertIn('Would remove 1 test disks', output.getvalue())
                clean_test_disks.main([str(root), str(report.parent)])
                clean_test_disks.main([str(root)])
            self.assertFalse(disk.exists())
            for path in (incomplete, mounted, report, log, symlink):
                self.assertTrue(path.exists(), str(path))

    def test_container_owned_file_removal_uses_sudo_for_only_the_selected_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            disk = self.make_disk(Path(temporary), 'a')
            with (patch.object(Path, 'unlink', side_effect=PermissionError),
                  patch.object(clean_test_disks.subprocess, 'run') as elevated):
                clean_test_disks.clean([(disk, 512)])
            elevated.assert_called_once_with(['sudo', 'rm', '-f', '--', str(disk)], check=True)


class CleanTmpTest(unittest.TestCase):
    def test_sweep_removes_prefix_entries_and_preserves_git_and_paths_in_use(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            scratch = root / 'crowdb-scratch'
            worktree = root / 'crowdb-with-git/nested'
            mounted = root / 'crowdb-mounted'
            active = root / 'crowdb-active'
            bind_mount = root / 'crowdb-bind'
            for directory in (scratch, worktree, mounted, active, bind_mount):
                directory.mkdir(parents=True)
            (worktree / '.git').write_text('gitdir: elsewhere')
            (scratch / 'artifact').write_text('generated')
            loose = root / 'crowdb-test.log'
            loose.touch()
            unrelated = root / 'unrelated.log'
            unrelated.touch()
            link = root / 'crowdb-link'
            link.symlink_to(worktree, target_is_directory=True)
            settings = dict(mounts={mounted}, bind_sources={bind_mount / 'node'})
            with (patch.object(clean_tmp, 'process_paths', return_value={active / 'client'}),
                  contextlib.redirect_stdout(io.StringIO()) as output):
                clean_tmp.clean(root, **settings, dry_run=True)
                self.assertTrue(scratch.exists())
                self.assertIn(f'Would remove temporary path: {scratch}', output.getvalue())
                clean_tmp.clean(root, **settings, dry_run=False)
            for path in (scratch, loose, link):
                self.assertFalse(path.exists(), str(path))
            for path in (worktree / '.git', mounted, active, bind_mount, unrelated):
                self.assertTrue(path.exists(), str(path))

    def test_idle_rpc_locks_are_removed_and_locked_files_are_kept(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            active = root / 'crowdb-rpc-port-10001.lock'
            idle = root / 'crowdb-rpc-port-10002.lock'
            idle.touch()
            with (active.open('wb') as stream, patch.object(clean_tmp, 'process_paths', return_value=set()),
                  contextlib.redirect_stdout(io.StringIO()) as output):
                fcntl.flock(stream, fcntl.LOCK_EX)
                clean_tmp.clean(root, mounts=set(), bind_sources=set(), dry_run=True)
                self.assertTrue(idle.exists())
                self.assertIn('Would remove 1 idle RPC port lock files', output.getvalue())
                clean_tmp.clean(root, mounts=set(), bind_sources=set(), dry_run=False)
                self.assertFalse(idle.exists())
                self.assertTrue(active.exists())

    def test_privileged_git_check_keeps_repositories_in_restricted_directories(self):
        scratch = Path('/tmp/crowdb-restricted')
        with (patch.object(clean_tmp.subprocess, 'run') as elevated,
              patch.object(clean_tmp.shutil, 'rmtree') as remove):
            elevated.return_value.stdout = str(scratch / 'restricted/project/.git') + '\n'
            self.assertFalse(clean_tmp.remove_directory(scratch, verify_with_sudo=True))
            remove.assert_not_called()


if __name__ == '__main__':
    unittest.main()
