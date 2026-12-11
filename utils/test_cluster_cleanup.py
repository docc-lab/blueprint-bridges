import datetime
import unittest

import cluster_cleanup

NOW = datetime.datetime(2026, 12, 11, 6, 0, tzinfo=datetime.timezone.utc)


def ago(minutes):
    return (NOW - datetime.timedelta(minutes=minutes)).isoformat().replace('+00:00', 'Z')


def ns(name, labels=None, annotations=None):
    return {'metadata': {'name': name, 'labels': labels or {}, 'annotations': annotations or {}}}


def res(namespace, name, kind='Deployment', blueprint=True):
    labels = {'io.kompose.service': name} if blueprint else {'app': name}
    return {'kind': kind, 'metadata': {'namespace': namespace, 'name': name, 'labels': labels}}


def pod(namespace, name, minutes_old=120, blueprint=True, cpu=None):
    labels = {'io.kompose.service': name.rsplit('-', 2)[0]} if blueprint else {'app': name}
    container = {'name': 'c'}
    if cpu:
        container['resources'] = {'requests': {'cpu': cpu}}
    return {'metadata': {'namespace': namespace, 'name': name, 'labels': labels,
                         'creationTimestamp': ago(minutes_old)},
            'spec': {'containers': [container]}, 'status': {'phase': 'Running'}}


class PlanTests(unittest.TestCase):
    def test_leftover_one_shot_in_default_is_removed_for_a_sweep(self):
        """The case that broke a sweep: an earlier one-shot deployment in default, 10 minutes old."""
        r = cluster_cleanup.plan(
            [ns('default'), ns('dsb-ssd-ramp'), ns('registry')],
            [pod('default', 'social-db-pb-es-ctr-569876f7-68x48', 10, cpu='4600m'),
             pod('default', 'nfs-subdir-external-provisioner-5c8bf6-abcde', blueprint=False),
             pod('registry', 'docker-registry-77975d85c5-g5pvj', blueprint=False, cpu='100m'),
             pod('kube-system', 'calico-node-x', blueprint=False, cpu='150m')],
            [res('default', 'social-db-pb-es-ctr'), res('default', 'social-db-pb-es-ctr', 'Service'),
             res('default', 'nfs-subdir-external-provisioner', blueprint=False)],
            target='dsb-ssd-ramp', include_target=True, now=NOW)
        self.assertEqual([x['metadata']['name'] for x in r['remove']['default']], ['social-db-pb-es-ctr'] * 2)
        self.assertEqual(r['blocked'], {})
        self.assertEqual(r['others'], [])   # the registry and system pods are not "other workloads"

    def test_running_sweep_is_never_removed(self):
        by_age = cluster_cleanup.plan([ns('dsb-ssd-ramp')], [pod('dsb-ssd-ramp', 'jaeger-v-ctr-5977bdc69b-mjjj', 7)],
                                      [res('dsb-ssd-ramp', 'jaeger-v-ctr')], target='default', now=NOW)
        self.assertIn('dsb-ssd-ramp', by_age['blocked'])
        self.assertNotIn('dsb-ssd-ramp', by_age['remove'])
        by_heartbeat = cluster_cleanup.plan(
            [ns('dsb-ssd-ramp', annotations={cluster_cleanup.HEARTBEAT: ago(20), cluster_cleanup.STAGE: 'prefill'})],
            [], [res('dsb-ssd-ramp', 'jaeger-v-ctr')], target='dsb-ssd-ramp', include_target=True, now=NOW)
        self.assertIn('dsb-ssd-ramp', by_heartbeat['blocked'])

    def test_sweep_between_points_blocks(self):
        """Torn down for the next point: only terminating pods, or only the heartbeat, are left."""
        terminating = cluster_cleanup.plan([ns('dsb-ssd-ramp')], [pod('dsb-ssd-ramp', 'jaeger-v-ctr-5977bdc69b-mjjj', 9)],
                                           [], target='default', now=NOW)
        self.assertIn('dsb-ssd-ramp', terminating['blocked'])
        heartbeat = cluster_cleanup.plan(
            [ns('dsb-ssd-ramp', annotations={cluster_cleanup.HEARTBEAT: ago(1), cluster_cleanup.STAGE: 'deploy'})],
            [], [], target='default', now=NOW)
        self.assertIn('dsb-ssd-ramp', heartbeat['blocked'])
        self.assertEqual(heartbeat['remove'], {})

    def test_finished_or_stale_sweep_is_removed(self):
        failed = cluster_cleanup.plan(
            [ns('dsb-ssd-ramp', annotations={cluster_cleanup.HEARTBEAT: ago(5), cluster_cleanup.STAGE: 'failed'})],
            [pod('dsb-ssd-ramp', 'jaeger-v-ctr-5977bdc69b-mjjj', 19)], [res('dsb-ssd-ramp', 'jaeger-v-ctr')],
            target='dsb-ssd-ramp', include_target=True, now=NOW)
        self.assertIn('dsb-ssd-ramp', failed['remove'])
        stale = cluster_cleanup.plan([ns('dsb-numadefault')], [], [res('dsb-numadefault', 'post-db-nt-ctr')],
                                     target='default', now=NOW)
        self.assertIn('dsb-numadefault', stale['remove'])

    def test_target_is_left_to_its_own_script_unless_included(self):
        r = cluster_cleanup.plan([ns('default')], [], [res('default', 'text-service-v-ctr')], target='default', now=NOW)
        self.assertEqual(r['remove'], {})

    def test_other_workloads_are_reported_never_removed(self):
        r = cluster_cleanup.plan([ns('ml')], [pod('ml', 'trainer-7d9f-x', blueprint=False, cpu='4')],
                                 [res('ml', 'trainer', blueprint=False)], target='default', now=NOW)
        self.assertEqual(r['remove'], {})
        self.assertEqual(r['others'], [('ml', 'trainer-7d9f-x', 4.0)])


if __name__ == '__main__':
    unittest.main()
