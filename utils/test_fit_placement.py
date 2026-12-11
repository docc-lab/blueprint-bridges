import unittest

import deployment_checks
import fit_placement as fp
import gen_node_pinning as g


def node(name, cpu='40', taint=False):
    doc = {'metadata': {'name': name, 'labels': {'kubernetes.io/hostname': name}}, 'spec': {},
           'status': {'allocatable': {'cpu': cpu, 'memory': '12Gi'},
                      'conditions': [{'type': 'Ready', 'status': 'True'}]}}
    if taint:
        doc['spec']['taints'] = [{'key': 'node-role.kubernetes.io/control-plane', 'effect': 'NoSchedule'}]
    return doc


def system_pod(node_name, cpu='350m'):
    return {'metadata': {'namespace': 'kube-system', 'name': 'proxy-' + node_name}, 'status': {'phase': 'Running'},
            'spec': {'nodeName': node_name, 'containers': [{'resources': {'requests': {'cpu': cpu}}}]}}


def cluster(workers, cpu):
    nodes = [node('node-0', cpu, taint=True)] + [node(f'node-{i}', cpu) for i in range(1, workers + 1)]
    return nodes, [system_pod(n['metadata']['name']) for n in nodes]


def deployments(placement):
    """One Deployment per placed service, pinned and sized as pin_nodes.py would do it."""
    docs = []
    for host, services in placement:
        for name, cpu in services:
            docs.append({'kind': 'Deployment', 'metadata': {'name': name}, 'spec': {'template': {'spec': {
                'nodeSelector': {'kubernetes.io/hostname': host},
                'containers': [{'resources': {'requests': {'cpu': f'{cpu}m'}, 'limits': {'cpu': f'{cpu}m'}}}]}}}})
    return docs


class FitPlacementTests(unittest.TestCase):
    def test_reference_cluster_keeps_layouts_verbatim(self):
        capacity = fp.cluster_capacity(*cluster(9, '40'))
        for layout in (g.PLACEMENT, g.ANTI_AFFINITY_PLACEMENT):
            placement, note = fp.fit(layout, capacity=capacity)
            self.assertIs(placement, layout)
            self.assertIn('as written', note)

    def test_small_nodes_fit_and_keep_calling_services_apart(self):
        for workers in (9, 5, 3):
            nodes, pods = cluster(workers, '8')
            for layout, anti in ((g.PLACEMENT, False), (g.ANTI_AFFINITY_PLACEMENT, True)):
                placement, note = fp.fit(layout, anti_affinity=anti, capacity=fp.cluster_capacity(nodes, pods),
                                         log=lambda message: None)
                self.assertEqual(sorted(s for _, svcs in placement for s, _ in svcs),
                                 sorted(s for _, svcs in layout for s, _ in svcs), note)
                deployment_checks.check_capacity(deployments(placement), nodes)
                if anti:
                    for _, svcs in placement:
                        traced = fp._traced(svcs)
                        self.assertFalse(any(frozenset((a, b)) in fp.EDGES for a in traced for b in traced))

    def test_proportions_are_kept(self):
        nodes, pods = cluster(9, '8')
        placement, _ = fp.fit(g.ANTI_AFFINITY_PLACEMENT, anti_affinity=True, capacity=fp.cluster_capacity(nodes, pods))
        cpu = {s: c for _, svcs in placement for s, c in svcs}
        self.assertGreater(cpu['jaeger'], cpu['composepost-service'])
        self.assertGreater(cpu['usertimeline-db'], cpu['usertimeline-cache'])

    def test_benchmark_pods_do_not_count_as_used(self):
        nodes, pods = cluster(2, '8')
        pods.append({'metadata': {'namespace': 'dsb-ssd-ramp', 'name': 'composepost',
                                  'labels': {'io.kompose.service': 'composepost-service-v-ctr'}},
                     'status': {'phase': 'Running'},
                     'spec': {'nodeName': 'node-1', 'containers': [{'resources': {'requests': {'cpu': '6'}}}]}})
        self.assertEqual(fp.cluster_capacity(nodes, pods)['node-1'], 8000 - 350 - fp.COLLECTOR_CPU_M)

    def test_other_workloads_count_as_used(self):
        nodes, pods = cluster(2, '8')
        pods.append({'metadata': {'namespace': 'ml', 'name': 'trainer', 'labels': {'app': 'trainer'}},
                     'status': {'phase': 'Running'},
                     'spec': {'nodeName': 'node-1', 'containers': [{'resources': {'requests': {'cpu': '2'}}}]}})
        self.assertEqual(fp.cluster_capacity(nodes, pods)['node-1'], 8000 - 350 - 2000 - fp.COLLECTOR_CPU_M)



class PerNodeSizeTests(unittest.TestCase):
    def test_reference_sizes_on_large_nodes(self):
        sizes = fp.per_node_sizes({'node-1': {'cpu': 39000, 'memory': 180 * fp.GI}})
        self.assertEqual(sizes, (1000, 4 * fp.GI, 4 * fp.GI))

    def test_small_nodes_shrink_collector_and_heap(self):
        cpu, memory, heap = fp.per_node_sizes({'node-1': {'cpu': 7650, 'memory': int(11.5 * fp.GI)},
                                               'node-2': {'cpu': 39000, 'memory': 180 * fp.GI}})
        self.assertLess(cpu, 1000)
        self.assertLess(memory, 4 * fp.GI)
        self.assertLess(heap, 4 * fp.GI)
        self.assertLessEqual(memory + heap, int(11.5 * fp.GI) // 2)

    def test_manifests_unchanged_on_large_nodes(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'otelcol-x-ctr-daemonset.yaml'
            path.write_text('kind: DaemonSet\nmetadata: {name: otelcol-x-ctr}\nspec: {template: {spec: '
                            '{containers: [{name: c, resources: {requests: {cpu: "1", memory: 4Gi}}}]}}}\n')
            before = path.read_text()
            fp.fit_manifests(tmp, resources={'node-1': {'cpu': 39000, 'memory': 180 * fp.GI}},
                             log=lambda message: None)
            self.assertEqual(path.read_text(), before)


if __name__ == '__main__':
    unittest.main()
