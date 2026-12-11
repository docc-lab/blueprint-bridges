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

    def test_apply_adapt_keeps_fitted_store_sizes(self):
        """--adapt applies the real-work Jaeger/ES settings but keeps the CPU and heap fitted to the cluster."""
        with tempfile.TemporaryDirectory() as tmp:
            k8s = Path(tmp) / 'k8s'
            k8s.mkdir()
            def write(name, env, cpu):
                size = {'cpu': cpu}
                doc = {'kind': 'Deployment', 'metadata': {'name': name}, 'spec': {'template': {'metadata': {}, 'spec': {
                    'containers': [{'name': 'c', 'image': f'registry/{name}:t', 'env': [{'name': k, 'value': v} for k, v in env],
                                    'resources': {'requests': dict(size), 'limits': dict(size)}}]}}}}
                (k8s / f'{name}.yaml').write_text(yaml.safe_dump(doc))
            write('jaeger-x-ctr', [('ES_SERVER_URLS', 'http://elasticsearch-x-ctr:9200')], '2500m')
            write('elasticsearch-x-ctr', [('ES_JAVA_OPTS', '-Xms1024m -Xmx1024m')], '1')
            pinning = Path(tmp) / 'pin.yaml'
            pinning.write_text(yaml.safe_dump({'w1': [{'jaeger-x-ctr': {}}, {'elasticsearch-x-ctr': {}}]}))
            paper_profile.apply(k8s, pinning, 'docker_v_es_bd', adapt=True)
            jaeger = yaml.safe_load((k8s / 'jaeger-x-ctr.yaml').read_text())['spec']['template']['spec']['containers'][0]
            env = {e['name']: e['value'] for e in jaeger['env']}
            self.assertEqual(jaeger['resources']['limits']['cpu'], '2500m')
            self.assertEqual(env['GOMAXPROCS'], '3')
            self.assertEqual(env['ES_BULK_WORKERS'], '10')   # the real-work tuning is still applied
            es = yaml.safe_load((k8s / 'elasticsearch-x-ctr.yaml').read_text())['spec']['template']['spec']['containers'][0]
            env = {e['name']: e['value'] for e in es['env']}
            self.assertEqual(env['ES_JAVA_OPTS'], '-Xms1024m -Xmx1024m')
            self.assertEqual(es['resources']['requests']['cpu'], '1')
            # Jaeger waits for Elasticsearch, which may take longer to start than on the reference cluster.
            init = yaml.safe_load((k8s / 'jaeger-x-ctr.yaml').read_text())['spec']['template']['spec']['initContainers'][0]
            self.assertIn('curl -sf -o /dev/null http://elasticsearch-x-ctr:9200', init['command'][-1])
            self.assertEqual(init['image'], 'registry/elasticsearch-x-ctr:t')
            self.assertEqual(es['startupProbe']['failureThreshold'], 600)


if __name__ == '__main__':
    unittest.main()
