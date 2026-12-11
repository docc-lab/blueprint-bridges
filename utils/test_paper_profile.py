import tempfile
import unittest
from pathlib import Path

import yaml

import paper_profile


class PaperProfileTests(unittest.TestCase):
    def test_build_options(self):
        bridge = paper_profile.build_options('docker_cgpb_es_bd')
        self.assertIn('--reverse-truss', bridge)
        self.assertEqual(bridge[bridge.index('--cpd-min') + 1], '2')
        self.assertEqual(bridge[bridge.index('--cpd-max') + 1], '6')
        vanilla = paper_profile.build_options('docker_v_es_bd')
        self.assertNotIn('--reverse-truss', vanilla)
        self.assertIn('--anti-affinity', vanilla)
        with self.assertRaises(ValueError):
            paper_profile.build_options('docker_pb_es')

    def test_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            k8s = Path(tmp) / 'k8s'
            k8s.mkdir()
            def write(name, kind, container_env=()):
                doc = {'kind': kind, 'metadata': {'name': name}, 'spec': {'template': {'metadata': {}, 'spec': {
                    'containers': [{'name': 'c', 'env': [{'name': k, 'value': v} for k, v in container_env]}]}}}}
                (k8s / f'{name}.yaml').write_text(yaml.safe_dump(doc))
            write('text-service-x-ctr', 'Deployment', [('GOGC', '100')])
            write('otelcol-x-ctr', 'DaemonSet')
            write('jaeger-x-ctr', 'Deployment')
            write('tracepressure-service-x-ctr', 'Deployment')
            pinning = Path(tmp) / 'pin.yaml'
            pinning.write_text(yaml.safe_dump({'node-1': [{'text-service-x-ctr': {}}], 'node-2': [{'jaeger-x-ctr': {}}]}))
            paper_profile.apply(k8s, pinning, 'docker_pb_es_bd')
            service = yaml.safe_load((k8s / 'text-service-x-ctr.yaml').read_text())
            env = {e['name']: e['value'] for e in service['spec']['template']['spec']['containers'][0]['env']}
            self.assertEqual(env['GOGC'], 'off')
            self.assertEqual(env['GOMEMLIMIT'], '1GiB')
            self.assertEqual(service['spec']['strategy'], {'type': 'Recreate'})
            collector = yaml.safe_load((k8s / 'otelcol-x-ctr.yaml').read_text())
            terms = collector['spec']['template']['spec']['affinity']['nodeAffinity'][
                'requiredDuringSchedulingIgnoredDuringExecution']['nodeSelectorTerms']
            self.assertEqual(terms[0]['matchExpressions'][0]['values'], ['node-1'])
            jaeger = yaml.safe_load((k8s / 'jaeger-x-ctr.yaml').read_text())
            self.assertEqual(jaeger['spec']['template']['spec']['containers'][0]['resources']['limits']['cpu'], '24000m')
            self.assertFalse((k8s / 'tracepressure-service-x-ctr.yaml').exists())
            self.assertTrue((Path(tmp) / 'k8s-excluded' / 'tracepressure-service-x-ctr.yaml').exists())


if __name__ == '__main__':
    unittest.main()
