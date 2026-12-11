#!/usr/bin/env python3
"""Fresh-state Poisson ramp for a TRACED Social Network build (kind from state/variant.json).

Derived from the no-tracing controller in socialnet-ssd-ramp-poisson-20261210; differences:
collector DaemonSet (node-1..8 on the reference cluster), Jaeger and Elasticsearch stay in the manifests, the trace store
gets the real-work tuning, the namespace is fully torn down before each deploy, bridge SDK
configuration is verified, and collector metrics are snapshotted around each measurement."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import getpass
import grp
import gzip
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
REPO = Path(os.environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges'))
sys.path.insert(0, str(REPO / 'utils'))
import yaml
import deployment_checks
import benchmark_storage
from dsb_apps import APPS
APPS['snbd'] = dict(APPS['snbd'], nodeport=23231)
from run_dsb_sn_e2e import run_wrk, kube, now, teardown
from run_dsb_sn_nw import tune_elasticsearch, check_sdk_discovery, check_sdk_config
from prepare_dsb_sn_nw import tune_backend, REALWORK_STORE
from run_dsb_sn_nw import connections_for, app_state, prefill, configure_redis

NS = 'dsb-ssd-ramp'
SPEC = json.loads((ROOT / 'state/variant.json').read_text())
VARIANT = SPEC['variant']

# The cluster: the reference one (ten CloudLab c220g5 nodes) unless state/variant.json describes
# another (reproduce.sh --any-cluster). Nodes are referred to by their index in NODES; 0 is the head.
CLUSTER = SPEC.get('cluster', {})
NODES = CLUSTER.get('nodes', [f'node-{i}' for i in range(10)])
HEAD_IP = CLUSTER.get('head_ip', '10.10.1.1')
REGISTRY = CLUSTER.get('registry', '10.10.1.1:30000')
CAPTURE_INTERFACE = CLUSTER.get('capture_interface', 'vxlan.calico')
COLLECTOR_NODES = CLUSTER.get('collector_nodes', [f'node-{i}' for i in range(1, 9)])
# The interface carrying each node's Kubernetes address, discovered by reproduce.sh (NIC counters
# are read from it); the reference cluster's otherwise.
NICS = SPEC.get('nics') or {n: 'enp94s0f1' for n in NODES}
ADAPTED = bool(CLUSTER)   # placement and trace-store sizes come from the build (--paper --adapt)


def node_index(name):
    return NODES.index(name)
KIND = SPEC['kind']
CASE = dict(namespace=NS, variant=VARIANT, app='snbd', kind=KIND, name=KIND, sample_ratio=1.0,
            backend_tuning=REALWORK_STORE)
MANIFEST = Path(os.environ.get('SPIKEDIAG_MANIFEST', ROOT / 'manifest'))
REMOTE = '/run/blueprint-ssd-ramp'
# Poisson campaign: point warmup and measurement use exponential per-connection gaps
# (wrk2 -D exp). Seed/settle/prefill keep the fixed schedule so fixtures match the
# fixed-interval campaign in /storage/$USER/socialnet-ssd-ramp-20261210.
# Warmup and measurement arrivals: 'exp' (Poisson, the December sweeps) unless state/variant.json
# says 'fixed' (wrk2's fixed per-connection schedule, the earlier fixed-interval sweep).
WRK_GENERATOR = {'dist': SPEC.get('arrivals', 'exp')}
assert WRK_GENERATOR['dist'] in ('exp', 'fixed'), WRK_GENERATOR


def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + '\n')


def run(argv, **kwargs):
    return subprocess.run(list(map(str, argv)), check=True, **kwargs)


def ssh(node, command, **kwargs):
    return run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', NODES[node], command],
               capture_output=True, text=True, timeout=kwargs.pop('timeout', 90), **kwargs).stdout


def pod_pids_command(pod):
    """Shell that prints the PIDs of a pod's processes on its node, whatever the pod's QoS class and
    the kubelet's cgroup driver: every process whose cgroup path names the pod's UID."""
    uid = pod['metadata']['uid']
    return f"grep -l -s -e pod{uid.replace('-', '_')} -e pod{uid} /proc/[0-9]*/cgroup | cut -d/ -f3"


def pods():
    return json.loads(kube(NS, 'get', 'pods', '-l', f'retctx-e2e={VARIANT}', '-o', 'json'))


def status(**values):
    write(ROOT / 'status.json', dict(at=now(), **values))
    print(now(), json.dumps(values), flush=True)
    # The same on the namespace, so cluster_cleanup.py never removes a running sweep, and does
    # remove one that finished or failed. Best effort: the namespace may not exist yet.
    if values.get('stage'):
        subprocess.run(['kubectl', 'annotate', 'namespace', NS, '--overwrite',
                        f"blueprint.uservices/sweep-heartbeat={now()}",
                        f"blueprint.uservices/sweep-stage={values['stage']}"],
                       capture_output=True, timeout=30, check=False)


def prepare():
    source = REPO / 'examples/dsb_sn' / SPEC['build'] / 'k8s'
    MANIFEST.mkdir(exist_ok=True)
    images = {}
    for path in sorted(source.glob('*.yaml')):
        doc = yaml.safe_load(path.read_text())
        name = doc['metadata']['name']
        if name.startswith('tracepressure-'):
            continue
        doc['metadata']['namespace'] = NS
        doc['metadata'].setdefault('labels', {})['retctx-e2e'] = VARIANT
        if doc['kind'] in ('Deployment', 'DaemonSet'):
            if doc['kind'] == 'Deployment':
                doc['spec']['strategy'] = {'type': 'Recreate'}
            else:
                # collectors only where traced services run (node-9 holds Jaeger + Elasticsearch)
                doc['spec']['template']['spec'].setdefault('affinity', {})['nodeAffinity'] = {
                    'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [{
                        'matchExpressions': [{'key': 'kubernetes.io/hostname', 'operator': 'In',
                                              'values': COLLECTOR_NODES}]}]}}
            if not ADAPTED:   # an adapted build already sized the trace store for its cluster
                tune_backend(doc, REALWORK_STORE)
            pod = doc['spec']['template']
            pod['metadata'].setdefault('labels', {})['retctx-e2e'] = VARIANT
            for c in pod['spec']['containers']:
                tag = c['image']
                if tag not in images:
                    found = subprocess.run(['docker', 'image', 'inspect', tag], capture_output=True, text=True)
                    digests = [d for i in (json.loads(found.stdout) if found.returncode == 0 else [])
                               for d in i.get('RepoDigests', []) if d.startswith(REGISTRY + '/')]
                    if not digests:
                        sys.exit(f'{tag}: not on this machine, or not pushed to the registry {REGISTRY}. The build '
                                 f'{SPEC["build"]} names it; rebuild without --skip-build.')
                    images[tag] = digests[0]
                c['image'] = images[tag]
                c['imagePullPolicy'] = 'IfNotPresent'
                if '-service-' in name:
                    env = {e['name']: e for e in c.get('env', [])}
                    env.update({k: {'name': k, 'value': v} for k, v in
                                {'GOGC': 'off', 'GOMEMLIMIT': '1GiB', 'GODEBUG': 'gctrace=1',
                                 'GOMAXPROCS': '8', 'GC_INTERVAL_SEC': '0'}.items()
                                if not (ADAPTED and k == 'GOMAXPROCS')})   # adapted: the build's, from the fitted CPU
                    # bridge kinds: reverse-truss settings from state/variant.json
                    env.update({k: {'name': k, 'value': str(v)} for k, v in SPEC.get('service_env', {}).items()})
                    c['env'] = list(env.values())
        elif doc['kind'] == 'Service' and name.startswith('wrk2api-'):
            doc['spec']['type'] = 'NodePort'
            for p in doc['spec']['ports']:
                if p['port'] == 2000:
                    p['nodePort'] = 23231
        (MANIFEST / path.name).write_text(yaml.safe_dump(doc, sort_keys=False))
    deployment_checks.preflight(MANIFEST)
    write(ROOT / 'state/images.json', images)
    write(ROOT / 'state/case.json', CASE)
    write(ROOT / 'state/provenance.json', {
        'git_commit': run(['git', '-C', REPO, 'rev-parse', 'HEAD'], capture_output=True, text=True).stdout.strip(),
        'go': run(['go', 'version'], capture_output=True, text=True).stdout.strip(),
        'app': 'upstream-matching snbounded (uncapped despite historical name)',
        'tracing': SPEC, 'trace_store': REALWORK_STORE['name'],
        'application_cpu': 'fitted to the cluster (see the manifests)' if ADAPTED else 8,
        'gomaxprocs': 'from each CPU limit' if ADAPTED else 8, 'gogc': 'off', 'gomemlimit': '1GiB',
        'manifest_sha256': {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in MANIFEST.glob('*.yaml')},
    })
    status(stage='prepared', images=len(images))


def verify_redis_startup(directory):
    def cpuset(value):
        result = set()
        for item in value.strip().split(','):
            ends = list(map(int, item.split('-')))
            result.update(range(ends[0], ends[-1] + 1))
        return result
    results = []
    for pod in pods()['items']:
        if not any(p.get('containerPort') == 6379 for c in pod['spec']['containers'] for p in c.get('ports', [])):
            continue
        name = pod['metadata']['name']
        proc = kube(NS, 'exec', name, '--', 'cat', '/proc/1/status')
        fields = dict(line.split(':', 1) for line in proc.splitlines() if ':' in line)
        configured = kube(NS, 'exec', name, '--', 'redis-cli', 'CONFIG', 'GET', 'server-cpulist').splitlines()[-1]
        assert cpuset(fields['Cpus_allowed_list']) == cpuset(configured), (name, fields, configured)
        assert int(fields['Uid'].split()[0]) != 0, (name, fields['Uid'])
        logs = kube(NS, 'logs', name)
        policy = [line for line in logs.splitlines() if 'Blueprint Redis NUMA placement:' in line]
        assert len(policy) == 1, (name, policy)
        results.append({'pod': name, 'node': pod['spec']['nodeName'], 'status': proc,
                        'server_cpulist': configured, 'startup_policy': policy})
    assert len(results) == 3, results
    write(directory / 'redis-startup-verification.json', results)


def verify_ssd_storage(directory):
    evidence = []
    for pod in pods()['items']:
        if '-db-' not in pod['metadata']['name']:
            continue
        node = node_index(pod['spec']['nodeName'])
        volume = next(v for v in pod['spec']['volumes'] if v['name'] == 'data')
        path = volume['hostPath']['path']
        source = ssh(node, 'sudo findmnt -T ' + shlex.quote(path) + ' -n -o SOURCE').strip()
        rotation = ssh(node, 'lsblk -s -n -o ROTA ' + shlex.quote(source)).split()
        if not rotation or any(v != '0' for v in rotation):
            raise RuntimeError(f'{pod["metadata"]["name"]}: non-SSD backing {source}: {rotation}')
        evidence.append({'pod': pod['metadata']['name'], 'node': node, 'data_path': path,
                         'source': source, 'rotation': rotation})
    assert len(evidence) == 5, evidence
    write(directory / 'ssd-storage-verification.json', evidence)


def archive_ssd(path):
    """Move SSD data dirs of pods that no longer exist to each worker's HDD /storage (never delete).
    Each traced point leaves ~5-7 GB of Elasticsearch data on node-9's 63 GB SSD partition."""
    active = json.dumps([p['metadata']['uid'] for p in json.loads(run(['kubectl', 'get', 'pods', '-A', '-o', 'json'],
                                                                      capture_output=True, text=True).stdout)['items']])
    script = (ROOT / 'state/archive_ssd.py').read_text()
    def one(node):
        return node, json.loads(ssh(node, f"sudo env BLUEPRINT_ACTIVE_PODS={shlex.quote(active)} python3 -", input=script, timeout=900))
    write(path, dict(ThreadPoolExecutor(max_workers=len(NODES)).map(one, range(1, len(NODES)))))


def save_deploy_failure(directory):
    """After a failed rollout: every pod's status, and each unready pod's description and logs
    (current and previous container), in <point>/deploy-failure/. Nothing is deleted; the
    namespace stays as it failed for inspection."""
    out = directory / 'deploy-failure'
    out.mkdir(exist_ok=True)
    def capture(name, *args):
        r = subprocess.run(['kubectl', '-n', NS, *args], capture_output=True, text=True, timeout=60)
        (out / name).write_text(r.stdout + r.stderr)
    capture('pods.txt', 'get', 'pods', '-o', 'wide')
    capture('events.txt', 'get', 'events', '--sort-by=.lastTimestamp')
    for pod in json.loads(kube(NS, 'get', 'pods', '-o', 'json'))['items']:
        if all(c.get('ready') for c in pod['status'].get('containerStatuses', [])) and pod['status'].get('containerStatuses'):
            continue
        name = pod['metadata']['name']
        capture(f'{name}.describe.txt', 'describe', 'pod', name)
        capture(f'{name}.log', 'logs', name, '--all-containers', '--tail=300')
        capture(f'{name}.previous.log', 'logs', name, '--all-containers', '--previous', '--tail=300')
    print(f'deploy failed: pod logs and descriptions saved in {out}', flush=True)


def deploy(label, redis_save, redis_cpu=None):
    directory = ROOT / label
    directory.mkdir(exist_ok=True)
    status(stage='deploy', phase=label)
    archive_ssd(directory / 'ssd-archive.json')
    benchmark_storage.preflight(MANIFEST, directory / 'storage-preflight.json')
    run(['kubectl', 'apply', '-f', '-'], input=yaml.safe_dump({'apiVersion': 'v1', 'kind': 'Namespace',
                                                          'metadata': {'name': NS, 'labels': {'blueprint.uservices/sweep': 'true'}}}), text=True,
        capture_output=True)
    teardown(NS, directory)
    deadline = time.monotonic() + 180
    while json.loads(kube(NS, 'get', 'pods', '-o', 'json'))['items']:
        if time.monotonic() > deadline:
            raise RuntimeError('old pods remain')
        time.sleep(2)
    run(['kubectl', 'apply', '-f', MANIFEST], capture_output=True, text=True)
    try:
        # An adapted cluster may start Elasticsearch and the databases much more slowly.
        deployment_checks.wait(MANIFEST, timeout=1800 if ADAPTED else 600, namespace=NS)
    except Exception:
        save_deploy_failure(directory)
        raise
    verify_redis_startup(directory)
    benchmark_storage.verify(MANIFEST, NS, directory / 'storage-verification.json')
    check_sdk_discovery(CASE, directory)
    tune_elasticsearch(CASE, directory)
    collectors = [p for p in pods()['items'] if p['metadata']['name'].startswith('otelcol-')]
    assert sorted(p['spec']['nodeName'] for p in collectors) == sorted(COLLECTOR_NODES), collectors
    if redis_cpu is not None:
        p = next(p for p in pods()['items'] if p['metadata']['name'].startswith('hometimeline-cache-'))
        node = node_index(p['spec']['nodeName'])
        pid = ssh(node, f'for p in $({pod_pids_command(p)}); do if [ "$(cat /proc/$p/comm 2>/dev/null)" = redis-server ]; then echo $p; fi; done').strip()
        assert pid.isdigit(), pid
        applied = ssh(node, f'sudo taskset -pc {int(redis_cpu)} {pid}')
        write(directory / 'redis-affinity.json', {'node':node, 'pid':int(pid), 'cpu':int(redis_cpu), 'applied':applied})
    if redis_save != 'default':
        configure_redis(CASE, directory, '' if redis_save == 'off' else redis_save)
    status(stage='seed', phase=label)
    with (directory / 'seed.log').open('w') as log:
        run([sys.executable, REPO / 'examples/dsb_sn/scripts/init_social_graph.py', '--graph', 'socfb-Reed98',
             '--ip', HEAD_IP, '--port', '23231'], cwd=REPO / 'examples/dsb_sn/scripts', stdout=log, stderr=subprocess.STDOUT)
    result = run_wrk(directory / 'settle', 100, 30, 1001, connections=20, app='snbd')
    assert result['non_2xx_3xx'] == 0 and not any(result['socket_errors'].values()), result
    status(stage='prefill', phase=label)
    prefill(CASE, directory, 1001)
    write(directory / 'pods-start.json', pods())
    check_sdk_config(CASE)
    status(stage='ready', phase=label)


def start_samplers(label):
    def start(node):
        ssh(node, f'sudo install -d -o {getpass.getuser()} -g {grp.getgrgid(os.getgid()).gr_name} {REMOTE}')
        for name in ('spikediag_sampler.sh', 'spikediag_fastcg.py'):
            run(['scp', '-q', ROOT / 'state' / name, f'{NODES[node]}:{REMOTE}/{name}'])
        # Each run writes separate logs. Only our PID files are used when stopping.
        script = f'''rm -f /run/blueprint-ssd-ramp/stop
nohup sudo -n bash {REMOTE}/spikediag_sampler.sh 600 1 {shlex.quote(NICS[NODES[node]])} >{REMOTE}/sampler.stderr 2>&1 < /dev/null &
echo $! > {REMOTE}/sampler.pid
nohup sudo -n python3 {REMOTE}/spikediag_fastcg.py 600 0.1 >{REMOTE}/fastcg.stderr 2>&1 < /dev/null &
echo $! > {REMOTE}/fastcg.pid
'''
        ssh(node, script)
        return node
    list(ThreadPoolExecutor(max_workers=len(NODES)).map(start, range(len(NODES))))
    p = next(p for p in pods()['items'] if p['metadata']['name'].startswith('hometimeline-cache-'))
    node = node_index(p['spec']['nodeName'])
    pid = ssh(node, f'for p in $({pod_pids_command(p)}); do if [ "$(cat /proc/$p/comm 2>/dev/null)" = redis-server ]; then echo $p; fi; done').strip()
    assert pid.isdigit(), pid
    run(['scp', '-q', ROOT / 'state/redis_cpu_sampler.py', f'{NODES[node]}:{REMOTE}/redis_cpu_sampler.py'])
    ssh(node, f'nohup sudo -n python3 {REMOTE}/redis_cpu_sampler.py {pid} > {REMOTE}/redis-cpu.txt 2>&1 < /dev/null &')
    perf_start = ssh(node, f'''date +%s.%N
nohup sudo -n timeout -s INT 300 perf stat -x, -I 1000 -e {PERF_EVENTS} -t {pid} > {REMOTE}/redis-perf.stdout 2> {REMOTE}/redis-perf.csv < /dev/null &
echo $! > {REMOTE}/redis-perf.pid''').strip()
    write(ROOT / label / 'redis-perf-start.json', {'node':node, 'pid':int(pid), 'epoch':float(perf_start)})
    migrate_anchor = ssh(node, f'''python3 -c 'import time; print(time.time(), time.monotonic())'
nohup sudo -n timeout -s INT 300 perf record --clockid CLOCK_MONOTONIC -e migrate:mm_migrate_pages -c 100 -t {pid} -o {REMOTE}/redis-migrate.data > {REMOTE}/redis-migrate.stdout 2> {REMOTE}/redis-migrate.stderr < /dev/null &
echo $! > {REMOTE}/redis-migrate.pid''').split()
    write(ROOT / label / 'redis-migrate-start.json', {'epoch':float(migrate_anchor[0]), 'monotonic':float(migrate_anchor[1]), 'sample_period':100})
    write(ROOT / label / 'redis-process.json', {'node': node, 'pid': int(pid), 'pod': p['metadata']['name']})
    write(ROOT / label / 'samplers-start.json', {'at': now(), 'nodes': list(range(len(NODES))),
                                               'kernel_interval_s': 1.0, 'cgroup_interval_s': 0.1})


def stop_samplers(label):
    dest = ROOT / label / 'diag'
    dest.mkdir(exist_ok=True)
    def stop(node):
        ssh(node, 'sudo touch /run/blueprint-ssd-ramp/stop')
        time.sleep(1)
        for name, remote in [('sampler', '/run/blueprint-ssd-ramp/sampler.txt'), ('fastcg', '/run/blueprint-ssd-ramp/fastcg.txt')]:
            with (dest / f'{name}-node-{node}.txt.gz').open('wb') as out:
                run(['ssh', NODES[node], f'sudo gzip -c {remote}'], stdout=out)
        (dest / f'sampler-node-{node}.stderr').write_text(ssh(node, f'cat {REMOTE}/sampler.stderr {REMOTE}/fastcg.stderr'))
    list(ThreadPoolExecutor(max_workers=len(NODES)).map(stop, range(len(NODES))))
    redis = json.loads((ROOT / label / 'redis-process.json').read_text())
    (dest / 'redis-cpu.txt').write_text(ssh(redis['node'], f'cat {REMOTE}/redis-cpu.txt'))
    ssh(redis['node'], f'python3 - {REMOTE}/redis-perf.pid', input=(ROOT / 'state/stop_perf.py').read_text())
    (dest / 'redis-perf.csv').write_text(ssh(redis['node'], f'cat {REMOTE}/redis-perf.csv'))
    ssh(redis['node'], f'python3 - {REMOTE}/redis-migrate.pid', input=(ROOT / 'state/stop_perf.py').read_text())
    (dest / 'redis-migrate.stderr').write_text(ssh(redis['node'], f'cat {REMOTE}/redis-migrate.stderr'))
    with (dest / 'redis-migrate.data').open('wb') as out:
        run(['ssh', NODES[redis['node']], f'sudo cat {REMOTE}/redis-migrate.data'], stdout=out)
    (dest / 'redis-migrate.txt').write_text(ssh(redis['node'], f'sudo perf script -i {REMOTE}/redis-migrate.data'))
    write(dest / 'pods-all.json', pods())


def start_captures(label, point, capture_snaplen=None):
    current = pods()
    by_base = {p['metadata']['name'].split('-' + VARIANT)[0]: p for p in current['items']}
    specs = [(0, 'node-0', CAPTURE_INTERFACE, 'tcp port 2000')]
    def start(spec):
        node, tag, interface, filt = spec
        remote = f'{REMOTE}/{label}/{point}'
        ssh(node, f'mkdir -p {remote}')
        snaplen = str(capture_snaplen) if capture_snaplen is not None else ('192' if tag.endswith('-db') else '0')
        cmd = shlex.join(['sudo', '-n', 'tcpdump', '-i', interface, '-s', snaplen, '-B', '8192', '-U', '-w',
                          f'{remote}/{tag}.pcap', filt])
        pid = ssh(node, f'nohup {cmd} >{remote}/{tag}.stderr 2>&1 < /dev/null & echo $!').strip()
        return {'node': node, 'tag': tag, 'pid': int(pid), 'remote': remote, 'interface': interface, 'filter': filt, 'snaplen': int(snaplen)}
    captures = list(ThreadPoolExecutor(max_workers=5).map(start, specs))
    write(ROOT / label / point / 'capture-processes.json', captures)
    time.sleep(0.5)
    return captures


def stop_captures(captures, directory):
    # Let the packet socket retire its last capture block after wrk exits.
    time.sleep(1.2)
    def stop(c):
        # sudo normally execs tcpdump; signal descendants too when it uses a monitor process.
        ssh(c['node'], f"sudo pkill -INT -P {c['pid']} || true\nsudo kill -INT {c['pid']} || true")
        time.sleep(0.7)
        remote = c['remote']
        log = ssh(c['node'], f"cat {remote}/{c['tag']}.stderr")
        (directory / f"{c['tag']}.stderr").write_text(log)
        if c['node'] == 0:
            path = Path(remote) / f"{c['tag']}.pcap"
            target = directory / f"{c['tag']}.pcap"
            if not target.exists():
                target.symlink_to(path)
        else:
            run(['scp', '-q', f"{NODES[c['node']]}:{remote}/{c['tag']}.pcap", directory / f"{c['tag']}.pcap"])
        return log.strip().splitlines()[-3:]
    return list(ThreadPoolExecutor(max_workers=5).map(stop, captures))


def save_logs(directory):
    current = pods()
    write(directory / 'pods.json', current)
    out = directory / 'logs'
    out.mkdir(exist_ok=True)
    def get(p):
        name = p['metadata']['name']
        text = kube(NS, 'logs', name, '--timestamps=true', timeout=60)
        with gzip.open(out / (name + '.log.gz'), 'wt') as f:
            f.write(text)
    list(ThreadPoolExecutor(max_workers=12).map(get, current['items']))


def nic_snapshot(path):
    def one(node):
        try:
            text = ssh(node, f'sudo ethtool -S {shlex.quote(NICS[NODES[node]])}')
        except subprocess.SubprocessError as error:   # diagnostics: never abort a measured point
            return NODES[node], {'error': repr(error), 'stderr': getattr(error, 'stderr', None)}
        values = {}
        for line in text.splitlines():
            key, sep, value = line.strip().partition(':')
            if sep and value.strip().isdigit():
                values[key] = int(value)
        return NODES[node], values
    write(path, {'at': now(), 'interfaces': NICS,
                 'nodes': dict(ThreadPoolExecutor(max_workers=len(NODES)).map(one, range(len(NODES))))})


def redis_snapshot(directory, tag):
    text = kube(NS, 'exec', f'deployment/hometimeline-cache-{VARIANT}-ctr', '--', 'redis-cli', 'INFO', 'all')
    (directory / f'redis-{tag}.txt').write_text(text)
    text = kube(NS, 'exec', f'deployment/hometimeline-cache-{VARIANT}-ctr', '--', 'redis-cli', '--raw', 'SLOWLOG', 'GET', '128')
    (directory / f'redis-slowlog-{tag}.txt').write_text(text)
    text = kube(NS, 'exec', f'deployment/hometimeline-cache-{VARIANT}-ctr', '--', 'redis-cli', '--raw', 'LATENCY', 'LATEST')
    (directory / f'redis-latency-{tag}.txt').write_text(text)
    for p in pods()['items']:
        if not p['metadata']['name'].startswith(('hometimeline-service-', 'hometimeline-cache-')):
            continue
        node = node_index(p['spec']['nodeName'])
        pids = pod_pids_command(p)
        command = f'p=$({pids} | head -1); sudo cat /proc/$p/net/snmp /proc/$p/net/netstat'
        (directory / (p['metadata']['name'].split('-nt-es-')[0] + f'-tcp-{tag}.txt')).write_text(ssh(node, command))
        if p['metadata']['name'].startswith('hometimeline-cache-'):
            command = f'''for p in $({pids}); do
if [ "$(cat /proc/$p/comm)" = redis-server ]; then
echo PID=$p
sudo cat /proc/$p/status /proc/$p/sched /proc/$p/numa_maps /proc/$p/stat
fi
done'''
            (directory / f'redis-process-{tag}.txt').write_text(ssh(node, command))


def collector_metrics(path):
    from run_dsb_sn_e2e import get_http, prometheus
    out = {}
    for p in pods()['items']:
        if p['metadata']['name'].startswith('otelcol-'):
            try:
                out[p['spec']['nodeName']] = prometheus(get_http(f"http://{p['status']['podIP']}:8888/metrics"))
            except Exception as error:  # best-effort: never abort a measured point
                out[p['spec']['nodeName']] = {'error': repr(error)}
    write(path, {'at': now(), 'collectors': out})


def measure(label, rates, seconds, seed, point_warmup=0, connections=None, capture_snaplen=None):
    directory = ROOT / label
    directory.mkdir(exist_ok=True)
    write(directory / 'protocol.json', {'rates': rates, 'seconds': seconds, 'seed': seed,
                                       'point_warmup_seconds': point_warmup, 'connections_override': connections,
                                       'state_reset': 'fresh deployment and fixture before this phase' if (directory / 'pods-start.json').exists() else 'none in this phase; reused live application state',
                                       'capture_directory': REMOTE,
                                       'manifest_directory': str(MANIFEST),
                                       'captures': 'head-node HTTP only, full packets in /run tmpfs',
                                       'wrk_binary': shutil.which('wrk'),
                                       'wrk_sha256': hashlib.sha256(Path(shutil.which('wrk')).read_bytes()).hexdigest(),
                                       'wrk_stagger_connections': os.environ.get('WRK_STAGGER_CONNECTIONS', ''),
                                       'wrk_generator': WRK_GENERATOR})
    start_samplers(label)
    try:
        for rate in rates:
            point = directory / f'rate-{rate:05d}'
            point.mkdir(exist_ok=False)
            if point_warmup:
                status(stage='point-warmup', phase=label, rate=rate, seconds=point_warmup)
                run_wrk(point / 'warmup', rate, point_warmup, seed+3000,
                        connections=connections or connections_for(rate), app='snbd', generator=WRK_GENERATOR)
            status(stage='measuring', phase=label, rate=rate, seconds=seconds)
            write(point / 'pods.json', pods())
            app_state(CASE, point / 'app-before.json', strict=True)
            nic_snapshot(point / 'nic-before.json')
            redis_snapshot(point, 'before')
            collector_metrics(point / 'collector-metrics-before.json')
            captures = start_captures(label, point.name, capture_snaplen)
            try:
                result = run_wrk(point, rate, seconds, seed, connections=connections or connections_for(rate), app='snbd', generator=WRK_GENERATOR)
            finally:
                capture_status = stop_captures(captures, point)
                write(point / 'capture-status.json', capture_status)
            collector_metrics(point / 'collector-metrics-after.json')
            app_state(CASE, point / 'app-after.json', strict=True)
            nic_snapshot(point / 'nic-after.json')
            redis_snapshot(point, 'after')
            save_logs(point)
            status(stage='point-complete', phase=label, rate=rate,
                   **{k: result[k] for k in ('completed_rps', 'mean_ms', 'p99_ms', 'max_ms', 'non_2xx_3xx', 'socket_errors')})
            if result['completed_rps'] < rate * .85 or result['non_2xx_3xx'] > result['completed_requests'] * .01:
                status(stage='overload-stop', phase=label, rate=rate)
                break
    finally:
        stop_samplers(label)
    status(stage='phase-complete', phase=label)


PERF_EVENTS = 'task-clock,cycles,instructions,cache-references,cache-misses,context-switches,cpu-migrations,page-faults'


def rehearse():
    """Run every kind of node command a sweep uses, once, on every node, before anything is built
    or deployed, so that a cluster that differs from the reference one fails here, within a
    minute, instead of at the first measured point. Its own outputs go to REMOTE/rehearsal/; the
    samplers write there too, never to the files a sweep uses."""
    user, group = getpass.getuser(), grp.getgrgid(os.getgid()).gr_name
    test = f'{REMOTE}/rehearsal'
    placed = json.loads(run(['kubectl', 'get', 'pods', '-A', '-o', 'json'], capture_output=True, text=True).stdout)['items']

    def on(node):
        name, nic = NODES[node], NICS[NODES[node]]
        results = []

        def check(what, command, ok=lambda out: True, local=None):
            argv = [str(x) for x in (local or ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', name, command])]
            try:
                r = subprocess.run(argv, capture_output=True, text=True, timeout=60)
                passed = r.returncode == 0 and ok(r.stdout)
                detail = '' if passed else f'exit {r.returncode}: ' + ' | '.join((r.stderr + r.stdout).strip().splitlines()[-3:])
            except subprocess.TimeoutExpired:
                passed, detail = False, 'timed out after 60 s'
            results.append({'node': name, 'check': what, 'command': command or ' '.join(argv),
                            'ok': passed, 'detail': detail})
            return passed

        counters = lambda out: any(v.strip().isdigit() for l in out.splitlines() for v in l.split(':')[1:])
        check('passwordless sudo', 'sudo -n true')
        check('python3 and gzip', 'command -v python3 && command -v gzip')
        check(f'NIC counters (ethtool -S {nic}, the interface with the node\'s Kubernetes address)',
              f'sudo -n ethtool -S {shlex.quote(nic)}', counters)
        if check('working directory', f'sudo -n install -d -o {user} -g {group} {REMOTE} {test}'):
            for script in ('spikediag_sampler.sh', 'spikediag_fastcg.py'):
                check(f'copy {script}', '', local=['scp', '-q', ROOT / 'state' / script, f'{name}:{test}/{script}'])
            check(f'kernel sampler (reads /sys/class/net/{nic})',
                  f'sudo -n env SPIKEDIAG_OUT={test}/sampler.txt SPIKEDIAG_STOP={test}/stop timeout 20 '
                  f'bash {test}/spikediag_sampler.sh 2 1 {shlex.quote(nic)} && grep "^nic " {test}/sampler.txt | head -1',
                  lambda out: len(out.split()) == 8)
            check('pod cgroups (cgroup v2, systemd driver: /sys/fs/cgroup/kubepods.slice)',
                  'test -d /sys/fs/cgroup/kubepods.slice')
            check('cgroup sampler',
                  f'sudo -n env SPIKEDIAG_OUT={test}/fastcg.txt SPIKEDIAG_STOP={test}/stop timeout 20 '
                  f'python3 {test}/spikediag_fastcg.py 1 0.1 && test -s {test}/fastcg.txt')
            pod = next((p for p in placed if p['spec'].get('nodeName') == name and p['status'].get('phase') == 'Running'), None)
            if pod:
                check(f"pod process lookup ({pod['metadata']['namespace']}/{pod['metadata']['name']})",
                      pod_pids_command(pod) + ' | head -1', lambda out: out.strip().isdigit())
            if node and not check('perf installed', 'command -v perf'):
                results[-1]['detail'] = 'perf is not installed (reproduce.sh --install-tools installs it on every node)'
            elif node:   # Redis runs on a worker; perf samples it there
                check('perf counters', f'sleep 5 & t=$!; sudo -n timeout -s INT 2 perf stat -x, -I 1000 -e {PERF_EVENTS} -t $t '
                      '2>&1 >/dev/null | grep -c task-clock', lambda out: out.strip().isdigit() and int(out) > 0)
                check('perf tracepoint migrate:mm_migrate_pages',
                      f'sudo -n perf record --clockid CLOCK_MONOTONIC -e migrate:mm_migrate_pages -c 100 -o {test}/migrate.data '
                      f'-- sleep 0.2 && sudo -n perf script -i {test}/migrate.data >/dev/null')
                check('findmnt and lsblk (SSD checks)', 'command -v findmnt && command -v lsblk')
            if not node:
                check(f'packet capture (tcpdump -i {CAPTURE_INTERFACE})',
                      f'sudo -n timeout -s INT 2 tcpdump -i {shlex.quote(CAPTURE_INTERFACE)} -s 0 -B 8192 -U '
                      f'-w {test}/capture.pcap "tcp port 2000"; test -s {test}/capture.pcap')
        return results

    results = [r for rs in ThreadPoolExecutor(max_workers=len(NODES)).map(on, range(len(NODES))) for r in rs]
    write(ROOT / 'rehearsal.json', results)
    failed = [r for r in results if not r['ok']]
    for r in failed:
        print(f"  {r['node']}: {r['check']} failed\n      command: {r['command']}\n      {r['detail']}", flush=True)
    print(f'rehearsal: {len(results) - len(failed)} of {len(results)} checks passed on {len(NODES)} nodes', flush=True)
    if failed:
        sys.exit(1)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('action', choices=['prepare', 'deploy', 'measure', 'teardown', 'rehearse'])
    ap.add_argument('--label', default='scout')
    ap.add_argument('--redis-save', default='off')
    ap.add_argument('--rates', default='500,1000,2000,3000,4000,5000,6000,7000,8000')
    ap.add_argument('--seconds', type=int, default=45)
    ap.add_argument('--seed', type=int, default=1001)
    ap.add_argument('--point-warmup', type=int, default=0)
    ap.add_argument('--connections', type=int)
    ap.add_argument('--redis-cpu', type=int)
    ap.add_argument('--capture-snaplen', type=int)
    a = ap.parse_args()
    if a.action == 'rehearse':
        rehearse()
    elif a.action == 'prepare':
        prepare()
    elif a.action == 'deploy':
        deploy(a.label, a.redis_save, a.redis_cpu)
    elif a.action == 'measure':
        measure(a.label, list(map(int, a.rates.split(','))), a.seconds, a.seed, a.point_warmup, a.connections, a.capture_snaplen)
    else:
        run(['kubectl', '-n', NS, 'delete', '-f', MANIFEST, '--ignore-not-found=true', '--wait=true'])
