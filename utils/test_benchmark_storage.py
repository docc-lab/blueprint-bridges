import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import yaml
import benchmark_storage as storage
import benchmark_storage_node as worker


def deployment(port=27017):
    return {'kind': 'Deployment', 'metadata': {'name': 'database'}, 'spec': {
        'selector': {'matchLabels': {'app': 'database'}}, 'template': {
            'metadata': {'labels': {'app': 'database'}}, 'spec': {
                'nodeSelector': {'kubernetes.io/hostname': 'node-2'},
                'containers': [{'name': 'db', 'image': 'registry/db:tested',
                                'ports': [{'containerPort': port}],
                                'command': ['original-entrypoint']}]
            }}}}


class StorageManifests(unittest.TestCase):
    def test_all_stores_preserve_commands_and_bind_per_pod_directories(self):
        for port, (owner, paths) in storage.STORES.items():
            with self.subTest(port=port):
                d = deployment(port)
                storage.prepare_documents([d], 'ssd')
                pod = d['spec']['template']['spec']; container = pod['containers'][0]
                self.assertEqual(container['command'], ['original-entrypoint'])
                self.assertEqual(pod['nodeSelector']['kubernetes.io/hostname'], 'node-2')
                self.assertEqual(pod['nodeSelector'][storage.LABEL], 'true')
                self.assertEqual({v['mountPath'] for v in container['volumeMounts']}, {p for _, p in paths})
                self.assertTrue(all('$(BLUEPRINT_STORAGE_POD_UID)' in v['subPathExpr'] for v in container['volumeMounts']))
                init = pod['initContainers'][0]
                self.assertEqual(init['image'], container['image'])
                self.assertEqual(init['command'][4], owner)
                self.assertEqual(init['securityContext']['runAsUser'], 0)
                self.assertEqual(pod['volumes'][0]['hostPath']['type'], 'Directory')

    def test_idempotence_and_explicit_opt_out(self):
        d = deployment()
        storage.prepare_documents([d], 'ssd')
        before = copy.deepcopy(d)
        storage.prepare_documents([d], 'ssd')
        self.assertEqual(d, before)
        storage.prepare_documents([d], 'off')
        pod = d['spec']['template']['spec']
        self.assertFalse(pod['initContainers'])
        self.assertFalse(pod['volumes'])
        self.assertFalse(pod['containers'][0]['volumeMounts'])
        self.assertNotIn(storage.LABEL, pod['nodeSelector'])

    def test_external_volume_is_not_overwritten(self):
        d = deployment()
        d['spec']['template']['spec']['containers'][0]['volumeMounts'] = [{'name': 'user-pvc', 'mountPath': '/data/db'}]
        with self.assertRaisesRegex(ValueError, 'existing data mount'):
            storage.prepare_documents([copy.deepcopy(d)], 'ssd')
        storage.prepare_documents([d], 'off')
        self.assertEqual(d['spec']['template']['spec']['containers'][0]['volumeMounts'][0]['name'], 'user-pvc')

    def test_no_store_does_not_require_storage(self):
        d = deployment(2000); before = copy.deepcopy(d)
        storage.prepare_documents([d], 'ssd')
        self.assertEqual(d, before)
        with patch.object(storage, 'kube') as kube:
            self.assertEqual(storage.preflight_documents([d]), {})
        kube.assert_not_called()

    def test_nondefault_container_uid_is_used_for_ownership(self):
        d = deployment(9200)
        d['spec']['template']['spec']['containers'][0]['securityContext'] = {'runAsUser': 1234, 'runAsGroup': 4321}
        storage.prepare_documents([d], 'ssd')
        self.assertEqual(d['spec']['template']['spec']['initContainers'][0]['command'][4], '1234:4321')

    def test_bad_policy_fails_closed(self):
        with self.assertRaises(ValueError):
            storage.prepare_documents([deployment()], 'best-effort')

    def test_preflight_fails_when_pinned_node_cannot_verify_ssd(self):
        d = deployment(); storage.prepare_documents([d], 'ssd')
        node = {'metadata': {'name': 'node-2', 'labels': {'kubernetes.io/hostname': 'node-2'}},
                'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        with patch.object(storage, 'kube', return_value=json.dumps({'items': [node]})), \
             patch.object(storage, 'configure_nodes', return_value={'node-2': {'error': 'HDD only'}}):
            with self.assertRaisesRegex(ValueError, 'HDD only'):
                storage.preflight_documents([d])

    def test_verify_requires_successful_init_and_log_evidence(self):
        d = deployment(); storage.prepare_documents([d], 'ssd')
        pod = {'metadata': {'name': 'db-pod', 'uid': 'uid'}, 'spec': {'nodeName': 'node-2'},
               'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        with patch.object(storage, 'kube', return_value=json.dumps({'items': [pod]})):
            with self.assertRaisesRegex(ValueError, 'have not succeeded'):
                storage.verify_documents([d])
        pod['status']['initContainerStatuses'] = [{'name': 'blueprint-ssd-0', 'state': {'terminated': {'exitCode': 0}}}]
        with patch.object(storage, 'kube', side_effect=[json.dumps({'items': [pod]}), 'wrong log']):
            with self.assertRaisesRegex(ValueError, 'missing SSD verification'):
                storage.verify_documents([d])
        pod['status']['conditions'][0]['status'] = 'False'
        with patch.object(storage, 'kube', return_value=json.dumps({'items': [pod]})):
            with self.assertRaisesRegex(ValueError, 'not Ready'):
                storage.verify_documents([d])


class WorkerStorage(unittest.TestCase):
    def test_pruning_rejects_nan_or_short_retention(self):
        for age in (float('nan'), float('inf'), 0, -1):
            with self.subTest(age=age), self.assertRaises(ValueError):
                worker.prune(set(), age)

    def test_lvm_on_ssd_and_mixed_media(self):
        ssd = {'name': '/dev/sdb', 'type': 'disk', 'rota': False}
        lvm = {'name': '/dev/dm-0', 'type': 'lvm', 'rota': False, 'children': [ssd]}
        self.assertEqual(worker.physical_disks([lvm]), ['/dev/sdb'])
        lvm['children'].append({'name': '/dev/sdc', 'type': 'disk', 'rota': True})
        with self.assertRaisesRegex(ValueError, 'not verified SSD'):
            worker.physical_disks([lvm])

    def test_unknown_and_virtual_media_rejected(self):
        for kind, rota in [('loop', False), ('disk', None), ('part', False), ('disk', True)]:
            with self.subTest(kind=kind, rota=rota), self.assertRaises(ValueError):
                worker.physical_disks([{'name': '/dev/test', 'type': kind, 'rota': rota}])

    def test_configure_never_adopts_or_relocates_existing_data(self):
        with tempfile.TemporaryDirectory() as t, patch.object(worker, 'ROOT', Path(t) / 'alias'):
            target = Path(t) / 'disk' / 'benchmark'; target.mkdir(parents=True)
            (target / 'valuable').write_text('keep')
            with patch.object(worker, 'inspect', return_value={'path': str(target)}):
                with self.assertRaisesRegex(ValueError, 'unmanaged'):
                    worker.configure(str(target))
                self.assertEqual((target / 'valuable').read_text(), 'keep')
                (target / worker.MARKER).touch()
                worker.configure(str(target))
                self.assertEqual(worker.ROOT.resolve(), target)
                with self.assertRaisesRegex(ValueError, 'refusing relocation'):
                    worker.configure(str(Path(t) / 'another'))

    def test_pruning_keeps_live_recent_unmarked_and_symlinked_data(self):
        with tempfile.TemporaryDirectory() as t, patch.object(worker, 'ROOT', Path(t) / 'root'):
            worker.ROOT.mkdir(); (worker.ROOT / worker.MARKER).touch()
            ids = [f'11111111-1111-1111-1111-{i:012d}' for i in range(6)]
            for uid in ids[:5]:
                p = worker.ROOT / uid; p.mkdir(); (p / '.blueprint-pod').write_text(uid)
                os.utime(p / '.blueprint-pod', (time.time()-7200, time.time()-7200))
            os.utime(worker.ROOT / ids[2] / '.blueprint-pod', None)
            (worker.ROOT / ids[3] / '.blueprint-pod').unlink()
            (worker.ROOT / ids[4] / '.blueprint-pod').write_text('wrong owner')
            external = Path(t) / 'external'; external.mkdir(); (external / 'keep').touch()
            (worker.ROOT / ids[5]).symlink_to(external, target_is_directory=True)
            self.assertEqual(worker.prune({ids[1]}), [ids[0]])
            self.assertTrue(all((worker.ROOT / uid).exists() for uid in ids[1:]))
            self.assertTrue((external / 'keep').exists())


class RunnerOrdering(unittest.TestCase):
    def test_storage_failure_happens_before_any_teardown(self):
        import run_dsb_sn_e2e as e2e
        import run_dsb_sn_nw as campaign
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp); source = path / 'manifest.yaml'
            source.write_text(yaml.safe_dump(deployment()))
            (path / 'build-complete.json').write_text(json.dumps({'manifest_sha256': hashlib.sha256(source.read_bytes()).hexdigest()}))
            case = {'case': str(path), 'namespace': 'test', 'variant': 'test'}
            for module, fn, args in [(e2e, e2e.deploy_seed, (case, path, False)), (campaign, campaign.deploy, (case, path))]:
                with self.subTest(runner=module.__name__), patch.object(module, 'teardown') as teardown, \
                     patch.object(storage, 'preflight_documents', side_effect=ValueError('HDD')):
                    with self.assertRaisesRegex(ValueError, 'HDD'):
                        fn(*args)
                    teardown.assert_not_called()



class StoragePolicyTests(unittest.TestCase):
    """Explicit value, then the environment, then the choice saved by setup, then ssd."""

    def setUp(self):
        import benchmark_storage
        self.module = benchmark_storage
        self.tmp = tempfile.TemporaryDirectory()
        self.saved = Path(self.tmp.name) / '.blueprint-storage'
        patcher = patch.object(benchmark_storage, 'SAVED_POLICY', self.saved)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, {}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop('BLUEPRINT_BENCHMARK_STORAGE', None)

    def test_default_is_ssd(self):
        self.assertEqual(self.module.policy(), 'ssd')

    def test_saved_choice_applies(self):
        self.saved.write_text('off\n')
        self.assertEqual(self.module.policy(), 'off')

    def test_environment_and_explicit_override_saved(self):
        self.saved.write_text('off\n')
        os.environ['BLUEPRINT_BENCHMARK_STORAGE'] = 'ssd'
        self.assertEqual(self.module.policy(), 'ssd')
        self.assertEqual(self.module.policy('off'), 'off')

    def test_invalid_saved_choice_is_rejected(self):
        self.saved.write_text('hdd\n')
        with self.assertRaises(ValueError):
            self.module.policy()


if __name__ == '__main__':
    unittest.main()
