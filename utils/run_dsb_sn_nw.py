#!/usr/bin/env python3
"""Tomislav-RetCtx: zero-work Social Network ramp runner (paper section 5.4 regime).

Reuses the real-work e2e helpers for wrk, telemetry snapshots, teardown, readiness
and trace capture. Differences: no seeding (services persist nothing), a single
pass over nine cases (five kinds at 100 % plus four traced kinds at 10 % sampling),
a 500..14000 step-500 ramp with a connection cap, passthrough collectors at
1 CPU / 4 GiB, and no trace capture for the no-tracing baseline.
"""
import argparse
import hashlib
import json
import urllib.error
import retctx_wire
import math
from pathlib import Path
import time
import urllib.request

from prepare_dsb_sn_e2e import REPO, write_json
import benchmark_storage
import yaml
from prepare_dsb_sn_nw import BRIDGES, COLLECTOR_PROFILES, COLLECTOR_RESOURCES, DISCOVERY, GATEWAY, app_gomaxprocs, cpu_count
from dsb_apps import APPS, app_name, app_of, entry_url  # Tomislav-RetCtx: per-application constants
import dsb_hotel_seed  # Tomislav-RetCtx (2026-10-29): larger hotel dataset seeded before the services start
from run_dsb_sn_e2e import (now, kube, get_http, snapshot, counter_deltas, run_wrk, teardown, ready, SEED,
                            sample_traces, capture_traces, settle_trace_samples, log_metrics)
from concurrent.futures import ThreadPoolExecutor

CONNECTION_CAP = 2500


def connections_for(rate, cap=CONNECTION_CAP):
    # Tomislav-RetCtx (2026-10-29): floor of 10 req/s per connection (100 ms budget per request) for
    # the 100-step ramps from 100 req/s; rate^2/20000 alone gives 1 connection at 100 req/s, which
    # a 50-100 ms request would starve.  Identical to the old formula at and above 2,000 req/s.
    return min(max(1, math.ceil(rate * rate / 20000), math.ceil(rate / 10)), cap)


def check_sources(root):
    for name, digest in json.loads((root / 'application-source-hashes.json').read_text()).items():
        assert hashlib.sha256((REPO / name).read_bytes()).hexdigest() == digest, name


def millicores(quantity):
    return int(round(float(quantity[:-1]) if quantity.endswith('m') else float(quantity) * 1000))


def http_json(url, method='GET', body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={'Content-Type': 'application/json'} if data else {})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=timeout) as response:
        return json.loads(response.read().decode() or 'null')


def backend_pods(case):
    pods = json.loads(kube(case['namespace'], 'get', 'pods', '-l', f'retctx-e2e={case["variant"]}', '-o', 'json'))['items']
    jaeger = next((p['status']['podIP'] for p in pods if p['metadata']['name'].startswith('jaeger-')), None)
    elastic = next((p['status']['podIP'] for p in pods if p['metadata']['name'].startswith('elasticsearch-')), None)
    # Tomislav-RetCtx: the clickhouse backend has no Elasticsearch pod; callers check for None.
    return (f'http://{jaeger}' if jaeger else None), (f'http://{elastic}:9200' if elastic else None)


def tune_elasticsearch(case, directory):
    """Tomislav-RetCtx: install the order-10 settings template next to Jaeger's order-0
    mapping templates (legacy templates merge by order; a composable template would
    hide Jaeger's mapping entirely). Runs before any span is stored."""
    tuning = case['backend_tuning']
    _, elastic = backend_pods(case)
    deadline = time.monotonic() + 180
    while True:
        try:
            health = http_json(f'{elastic}/_cluster/health')
            templates = http_json(f'{elastic}/_template/jaeger-span,jaeger-service')
            if health['status'] in ('green', 'yellow') and {'jaeger-span', 'jaeger-service'} <= set(templates):
                break
        except Exception:
            if time.monotonic() > deadline:
                raise
        assert time.monotonic() < deadline, 'Elasticsearch or Jaeger templates not ready'
        time.sleep(3)
    assert templates['jaeger-span']['order'] == 0, templates['jaeger-span']['order']
    if not tuning.get('index_template'):
        # Tomislav-RetCtx: real-work store (prepare_dsb_sn_nw.REALWORK_STORE) = Jaeger's own
        # templates only, as in the SN real-work e2e campaign; record that nothing was overridden.
        write_json(directory / 'es-template.json', {'installed': now(), 'health': health,
                                                    'jaeger_templates': templates, 'override': None,
                                                    'store': tuning.get('name')})
        return
    composable = http_json(f'{elastic}/_index_template').get('index_templates', [])
    assert not any(pattern.endswith('jaeger-span-*') for t in composable
                   for pattern in t['index_template']['index_patterns']), 'composable jaeger template present'
    http_json(f'{elastic}/_template/retctx-jaeger', 'PUT', tuning['index_template'])
    installed = http_json(f'{elastic}/_template/retctx-jaeger')['retctx-jaeger']
    wanted = tuning['index_template']['settings']['index']
    assert installed['order'] == tuning['index_template']['order'], installed
    assert installed['settings']['index']['refresh_interval'] == wanted['refresh_interval'], installed
    assert installed['settings']['index']['translog']['durability'] == wanted['translog']['durability'], installed
    write_json(directory / 'es-template.json', {'installed': now(), 'health': health, 'jaeger_templates': templates,
                                                'override': installed})


def verify_index(case, directory):
    """After the first spans are stored: the live jaeger-span index must carry the tuned
    settings and object-field tags (tags-as-fields), else stop before measuring."""
    tuning = case['backend_tuning']
    _, elastic = backend_pods(case)
    settings = http_json(f'{elastic}/jaeger-span-*/_settings')
    mappings = http_json(f'{elastic}/jaeger-span-*/_mapping')
    assert settings, 'no jaeger-span index yet'
    if not tuning.get('index_template'):
        # Tomislav-RetCtx: real-work store: Jaeger defaults must be in effect (no tuned leftovers)
        for name, item in settings.items():
            index = item['settings']['index']
            assert index.get('refresh_interval') in (None, '1s'), (name, index)
            assert 'translog' not in index or index['translog'].get('durability') != 'async', (name, index)
        state = {'checked': now(), 'settings': settings, 'store': tuning.get('name'),
                 'health': http_json(f'{elastic}/_cluster/health')}
        write_json(directory / 'es-index.json', state)
        return state
    for name, item in settings.items():
        index = item['settings']['index']
        assert index['number_of_shards'] == str(tuning['jaeger_env']['ES_NUM_SHARDS']), (name, index)
        assert index['number_of_replicas'] == str(tuning['jaeger_env']['ES_NUM_REPLICAS']), (name, index)
        assert index['refresh_interval'] == tuning['index_template']['settings']['index']['refresh_interval'], (name, index)
        assert index['translog']['durability'] == 'async', (name, index)
        assert index['merge']['scheduler']['max_thread_count'] == \
            str(tuning['index_template']['settings']['index']['merge']['scheduler']['max_thread_count']), (name, index)
        tag_fields = mappings[name]['mappings']['properties'].get('tag', {}).get('properties', {})
        assert tag_fields, f'{name}: no object tag fields; tags-as-fields not in effect'
    state = {'checked': now(), 'settings': settings,
             'tag_fields': {name: sorted(m['mappings']['properties']['tag']['properties']) for name, m in mappings.items()},
             'health': http_json(f'{elastic}/_cluster/health')}
    write_json(directory / 'es-index.json', state)
    return state


def knee_windows(case, directory, plan, measured, seed, state, status_path):
    """Tomislav-RetCtx (user 2026-09-24): adaptive repeat windows in THIS kind's knee region, after its climb.
    Region: the measured rates from from_fraction x (its best delivered rate) up to and including the first rate that
    delivered < 97 pct of offered. Per rate, 30 s windows (same deployment, new Lua seed per window, knee_gap_seconds
    apart) are added until the bootstrap 5-95 pct band of the POOLED p99 (wrk2 HdrHistogram spectra merged, see
    pool_latency.py) is within +-ci of the pooled value, with at least min_windows and at most max_windows (the
    climb's window counts). Extra windows are wrk only (rate-XXXXX/window-N/); loss comes from the climb's window."""
    import random
    from pool_latency import spectrum, cdf
    cfg = plan['knee_windows']
    best = max(r['completed_rps'] for r in measured)
    region = []
    for r in measured:
        if r['offered_rps'] >= cfg['from_fraction'] * best:
            region.append(r['offered_rps'])
            if r['completed_rps'] < 0.97 * r['offered_rps']:
                break
    rng = random.Random(seed)
    def pooled_q(wins, q=0.99):
        total = sum(n for _, n in wins)
        grid = sorted({v for w, _ in wins for v, _ in w})
        return next((x for x in grid if sum(n * cdf(w, x) for w, n in wins) / total >= q), grid[-1])
    state.update(stage='knee-settle', updated=now()); write_json(status_path, state)
    time.sleep(cfg.get('settle_seconds', 30))  # the climb ended past the plateau: let the backlog drain
    summary = {}
    for rate in region:
        point = directory / f'rate-{rate:05d}'
        wins, n, band = [spectrum(point / 'wrk.stdout')], 1, None
        while True:
            if n >= cfg['min_windows']:
                pooled = pooled_q(wins)
                boots = sorted(pooled_q([rng.choice(wins) for _ in wins]) for _ in range(cfg.get('bootstrap', 200)))
                band = (boots[int(0.05 * len(boots))], boots[int(0.95 * len(boots)) - 1])
                if (band[1] - band[0]) / 2 <= cfg['ci'] * pooled:
                    break
            if n >= cfg['max_windows']:
                break
            n += 1
            state.update(stage='knee-windows', offered_rps=rate, window=n, updated=now()); write_json(status_path, state)
            window = point / f'window-{n}'
            result = run_load(case, window, rate, plan['seconds_per_rate'], seed + 100 * n, connections=connections_for(rate), workload=plan.get('workload'),
                                   app=app_name(case))
            write_json(window / 'result.json', result)
            wins.append(spectrum(window / 'wrk.stdout'))
            time.sleep(cfg.get('gap_seconds', 8))
        summary[str(rate)] = {'windows': n, 'pooled_p99_ms': pooled_q(wins), 'band_5_95_ms': band}
        write_json(directory / 'knee-windows.json', {'region': region, 'best_delivered': best, 'config': cfg,
                                                     'summary': summary, 'updated': now()})


def backend_state(case, directory):
    jaeger, elastic = backend_pods(case)
    state = {'captured': now(), 'backend': case.get('backend', 'jaeger')}
    if elastic is None:
        # Tomislav-RetCtx: clickhouse backend; the shim's :14269/metrics carries the saved-span count.
        try:
            text = get_http(f'{jaeger}:14269/metrics')
            state['jaeger'] = {line.split(' ')[0]: float(line.rsplit(' ', 1)[1])
                               for line in text.splitlines() if line and not line.startswith('#')}
        except Exception as error:
            state['error'] = repr(error)
        write_json(directory / 'backend-final.json', state)
        return state
    try:
        state['indices'] = http_json(f'{elastic}/_cat/indices/jaeger-*?format=json&h=index,docs.count,store.size,pri,rep')
        state['stats'] = http_json(f'{elastic}/_stats/indexing,merge,refresh,flush?level=cluster')['_all']['primaries']
        state['write_pool'] = http_json(f'{elastic}/_cat/thread_pool/write?format=json&h=active,queue,rejected,completed')
        state['health'] = http_json(f'{elastic}/_cluster/health')
        text = get_http(f'{jaeger}:14269/metrics')
        totals = {}
        for line in text.splitlines():
            if line.startswith('jaeger_collector_spans_') or line.startswith('jaeger_bulk_index_'):
                name, value = line.split(' ')[0].split('{')[0], float(line.rsplit(' ', 1)[1])
                totals[name] = totals.get(name, 0.) + value
        state['jaeger'] = totals
    except Exception as error:
        state['error'] = repr(error)
    write_json(directory / 'backend-final.json', state)
    return state


def verify_deployment(case, directory):
    namespace, variant, kind = case['namespace'], case['variant'], case['kind']
    pods = ready(namespace, variant, case.get('expected_pods', 33))  # 25 deployments + 8 collectors (34 with clickhouse)
    write_json(directory / 'ready-pods.json', {'items': pods})
    tuning = case.get('backend_tuning')
    gomaxprocs_rule = json.loads((Path(case['case']) / 'build-complete.json').read_text()).get('app_gomaxprocs')
    collectors = [p for p in pods if p['metadata']['name'].startswith('otelcol-')]
    assert {p['spec']['nodeName'] for p in collectors} == {f'node-{i}' for i in range(1, 9)}
    for pod in pods:
        name = pod['metadata']['name']
        for container in pod['spec']['containers']:
            assert '@sha256:' in container['image'], name
            env = {e['name']: e.get('value') for e in container.get('env', [])}
            if '-service-' in name:
                # Tomislav-RetCtx (user 2026-11-08): roots fitted since then run GOMAXPROCS = ceil(CPU limit), at least
                # 2 (fit_cluster_8core*.py records app_gomaxprocs = 'cpu-limit'); older roots keep prepare's 8.
                if gomaxprocs_rule == 'cpu-limit':
                    assert env['GOMAXPROCS'] == str(app_gomaxprocs(container['resources']['limits']['cpu'])), \
                        (name, env['GOMAXPROCS'], container['resources']['limits']['cpu'])
                else:
                    assert gomaxprocs_rule is None and env['GOMAXPROCS'] == '8', (name, gomaxprocs_rule)
                # Tomislav-RetCtx: SDK retry policy exactly as the case records it (absent = off).
                assert env.get('BRIDGES_RETRY') == case.get('sdk_retry_mode'), (name, env.get('BRIDGES_RETRY'))
                if kind == 'nt':
                    # No app-side SDK: bridge variables must be absent. The build script
                    # bakes OTLP_RETRY/OTEL_SAMPLE_RATIO into every service; inert here.
                    assert not {'BRIDGE_KIND', 'REVERSE_TRUSS', 'RT_LEAF_REJECT'} & set(env), name
                else:
                    assert env['BRIDGE_KIND'] == kind and env['OTLP_RETRY'] == 'off', name
                    assert float(env['OTEL_SAMPLE_RATIO']) == case['sample_ratio'], (name, env['OTEL_SAMPLE_RATIO'])
                    reverse = case.get('reverse_truss', 'on') if kind in BRIDGES else 'off'
                    assert env['REVERSE_TRUSS'] == reverse, (name, env['REVERSE_TRUSS'], reverse)
                    assert env['RT_LEAF_REJECT'] == ('1' if reverse == 'on' else '0'), (name, env)
            if tuning and name.startswith(('jaeger-', 'elasticsearch-')):
                cpus = tuning['jaeger_cpus' if name.startswith('jaeger-') else 'elasticsearch_cpus']
                # The API server normalises quantities (26000m -> 26); compare in millicores.
                assert {key: millicores(container['resources'][key]['cpu']) for key in ('requests', 'limits')} == \
                    {'requests': cpus * 1000, 'limits': cpus * 1000}, (name, container['resources'])
                if name.startswith('jaeger-'):
                    assert all(env[k] == str(v) for k, v in tuning['jaeger_env'].items()), (name, env)
                    assert not set(tuning.get('jaeger_env_absent', ())) & set(env), (name, env)
                    assert env['GOMAXPROCS'] == str(cpus), env
                else:
                    heap = tuning['elasticsearch_heap']
                    assert env['ES_JAVA_OPTS'] == f'-Xms{heap} -Xmx{heap}', env
            # Tomislav-RetCtx: memcached must run with the app's server arguments (dsb_apps
            # cache_args: hotel -c 65536); a stock 1024-connection limit fails requests under load.
            if '-cache-' in name and app_of(case).get('cache_args'):
                assert container.get('args') == app_of(case)['cache_args'], (name, container.get('args'))
            # Tomislav-RetCtx: the gateway's GOMAXPROCS and image follow the same switches as the agents.
            if name.startswith('otelgw-'):
                gw_cpu = str(case.get('gateway_cpu') or GATEWAY['resources']['cpu'])
                if case.get('collector_gomaxprocs') == 'auto':
                    assert env.get('GOMAXPROCS') == str(cpu_count(gw_cpu)), (name, env.get('GOMAXPROCS'))
                if case.get('collector_image_override'):
                    assert container['image'] == case['collector_image_override'], (name, container['image'])
            if name.startswith('otelcol-'):
                wanted = COLLECTOR_PROFILES[case.get('collector_profile', 'passthrough')]['resources']
                assert container['resources'] == {key: dict(wanted) for key in ('requests', 'limits')}, \
                    (name, container['resources'])
                assert env['GOMEMLIMIT'] == COLLECTOR_PROFILES[
                    case.get('collector_profile', 'passthrough')]['env']['GOMEMLIMIT'], (name, env)
                # Tomislav-RetCtx: GOMAXPROCS pinned to the CPU limit when the case asks for it.
                if case.get('collector_gomaxprocs') == 'auto':
                    assert env.get('GOMAXPROCS') == str(cpu_count(wanted['cpu'])), (name, env.get('GOMAXPROCS'))
                if case.get('collector_image_override'):
                    assert container['image'] == case['collector_image_override'], (name, container['image'])
                if kind in BRIDGES:
                    response = json.loads(get_http(f"http://{pod['status']['podIP']}:8080/getFullConfig"))
                    assert response['config'] == (case.get('discovery') or app_of(case)['discovery']), response
                    write_json(directory / f'discovery-{pod["spec"]["nodeName"]}.json', response)


def namespace_exists(namespace):
    import subprocess
    return subprocess.run(['kubectl', 'get', 'namespace', namespace], capture_output=True).returncode == 0


def check_initialized(case, directory):
    """Tomislav-RetCtx: apps whose services seed their own databases (hotel) are verified before
    any load: exact row counts per collection (a restarted service re-runs its initializer and
    duplicates rows), zero restarts on every pod, and one live request through the entry service
    that must return data. Written to init-check.json; raises on any mismatch."""
    app = app_of(case)
    if app.get('social_graph'):
        # Tomislav-RetCtx: real-work Social Network: seed the social graph exactly as run_dsb_sn_e2e.deploy_seed
        # (962 users, 37624 follows through the wrk2api entry service); raise unless both counts come back.
        import re, subprocess, sys as _sys
        log = directory / 'seed.log'
        with log.open('w') as out:
            # Tomislav-RetCtx (2026-10-30): the seed script of THIS checkout (run_dsb_sn_e2e.SEED), not the main checkout's
            subprocess.run([_sys.executable, str(SEED),
                            '--ip', '10.10.1.1', '--port', str(app['nodeport']), '--limit', '200'],
                           cwd='/users/tomislav/DeathStarBench/socialNetwork', timeout=900, stdout=out, stderr=subprocess.STDOUT, check=True)
        text = log.read_text()
        assert 'Failed:' not in text and re.findall(r'Succeeded:\s*(\d+)', text) == ['962', '37624'], text[-2000:]
        write_json(directory / 'init-check.json', {'checked': now(), 'social_graph': 'users 962, follows 37624'})
        return None
    if not app['seed']:
        return None
    namespace, variant = case['namespace'], case['variant']
    pods = json.loads(kube(namespace, 'get', 'pods', '-l', f'retctx-e2e={variant}', '-o', 'json'))['items']
    by_base = {p['metadata']['name'].split('-' + variant + '-ctr')[0]: p for p in pods}
    result = {'checked': now(), 'counts': {}, 'restarts': {}, 'probe': None}
    # Tomislav-RetCtx (user 2026-10-29): a case seeded with a larger dataset (dsb_hotel_seed.install) holds a
    # marker document per database recording what its Job inserted; the exact expectation is stock + inserted,
    # and the Job itself must have succeeded (its pod may already be gone, the Job status stays).
    markers = None
    if case.get('hotel_seed'):
        job = json.loads(kube(namespace, 'get', 'job', case['seeding']['job'], '-o', 'json'))
        status = job.get('status', {})
        assert status.get('succeeded') == 1 and not status.get('failed'), status
        markers = {}
        for base in app['seed']:
            database = dsb_hotel_seed.TARGETS[base][1]
            out = kube(namespace, 'exec', by_base[base]['metadata']['name'], '--', 'mongo', '--quiet', '--eval',
                       f'JSON.stringify(db.getSiblingDB("{database}").seed_marker.findOne({{_id:"seed"}}))', timeout=60)
            markers[base] = json.loads(out.strip().splitlines()[-1])
            assert markers[base] and markers[base].get('inserted') is not None, (base, out[-500:])
        result['seeding'] = {'job': case['seeding']['job'], 'spec': case['hotel_seed'],
                             'markers': {b: {k: v for k, v in m.items() if k != '_id'} for b, m in markers.items()}}
    expected_counts = dsb_hotel_seed.expected_counts(app['seed'], markers)
    for base, collections in app['seed'].items():
        pod = by_base[base]['metadata']['name']
        for database, collection, _ in collections:
            out = kube(namespace, 'exec', pod, '--', 'mongo', '--quiet', '--eval',
                       f'db.getSiblingDB("{database}").getCollection("{collection}").countDocuments({{}})', timeout=60)
            count = int(out.strip().splitlines()[-1])
            result['counts'][f'{database}.{collection}'] = {'expected': expected_counts[f'{database}.{collection}'], 'found': count}
    # Tomislav-RetCtx: restarts summed per base over ALL its pods (the collector DaemonSet has 8;
    # keying by base alone kept only one of them). The trace store is recorded but not asserted:
    # Jaeger exits until Elasticsearch accepts connections, which gives jaeger exactly 2 restarts
    # on every Jaeger+ES deployment of the SN campaigns too (ready-pods.json of retctx-nwe2e-m5-*).
    # The rule exists for the seeding services (a restart re-runs the initializer) and the
    # databases/caches (a restart loses the seeded data), and those are all asserted.
    for pod in pods:
        base = pod['metadata']['name'].split('-' + variant + '-ctr')[0]
        result['restarts'][base] = result['restarts'].get(base, 0) + sum(
            c.get('restartCount', 0) for c in pod['status'].get('containerStatuses', []))
    STORE = ('jaeger', 'elasticsearch')
    result['restarts_not_asserted'] = {b: n for b, n in result['restarts'].items() if b in STORE}
    if app_name(case) == 'hotel':
        url = (entry_url(app) + '/SearchHandler?inDate=2015-04-09&outDate=2015-04-10'
               '&lat=37.7867&lon=-122.4112')  # hotel 1's coordinates
        # Tomislav-RetCtx (2026-10-29): with a seeding Job the services sit behind wait-seed init
        # containers and all become Ready within the same few seconds; the first probe can reach
        # the frontend before its first gRPC dial to the last-started service succeeds, which the
        # DSB frontend answers with HTTP 500 (seen once: retctx-hotelds-2k-20261029T185634Z, probe
        # 13 s after reserv-service logged "running", the same request answered 200 a minute
        # later).  Bounded retry, 5 s apart for at most 90 s; the attempt count is recorded.
        attempts = 0
        while True:
            attempts += 1
            try:
                body = json.loads(get_http(url, timeout=30))
                break
            except urllib.error.HTTPError as error:
                if error.code != 500 or attempts >= 18:
                    raise
                time.sleep(5)
        hotels = body.get('Ret0') or []
        result['probe'] = {'url': url, 'hotels_returned': len(hotels), 'attempts': attempts,
                           'ids': sorted(str(h.get('ID', '?')) for h in hotels)}
        # Tomislav-RetCtx: pre-fill the geo service's latitude cache one request at a time.
        # github.com/hailocab/go-geoindex (the DSB geo service's index) memoizes the length of a
        # degree of longitude per 0.1-degree latitude bin in a package-global map with no lock
        # (point.go lonDegreeDistance.get). The first concurrent queries that land in a new bin
        # race on it ("fatal error: concurrent map read and map write"): the geo service exits
        # and restarts, failing requests (seen twice, both in 10 rps smokes right after deploy).
        # Once every bin the workload touches exists the map is read-only, and concurrent reads
        # are safe. search-hotels.lua draws lat in 38.0235 +- 0.2405, so a sequential sweep of
        # 37.70..38.40 fills every bin before any concurrent load. No application code changes.
        swept = []
        for i in range(15):
            lat = 37.70 + 0.05 * i
            sweep = (entry_url(app) + '/SearchHandler?inDate=2015-04-09&outDate=2015-04-10'
                     f'&lat={lat:.4f}&lon=-122.0950')
            swept.append({'lat': round(lat, 4), 'hotels': len(json.loads(get_http(sweep, timeout=30)).get('Ret0') or [])})
        result['geo_cache_warmup'] = {'note': 'sequential latitude sweep, see comment in check_initialized',
                                      'requests': swept}
    write_json(directory / 'init-check.json', result)
    bad = {k: v for k, v in result['counts'].items() if v['expected'] != v['found']}
    assert not bad, f'seeded row counts differ: {bad}'
    restarted = {b: n for b, n in result['restarts'].items() if n and b not in STORE}
    assert not restarted, f"pods restarted during start-up: {restarted}"
    assert result['probe'] is None or result['probe']['hotels_returned'] > 0, result['probe']
    return result


def deploy(case, directory):
    source = Path(case['case']) / 'manifest.yaml'
    expected = json.loads((source.parent / 'build-complete.json').read_text())['manifest_sha256']
    assert hashlib.sha256(source.read_bytes()).hexdigest() == expected
    documents = list(yaml.safe_load_all(source.read_text()))
    benchmark_storage.prepare_documents(documents)
    benchmark_storage.preflight_documents(documents, directory / 'storage-preflight.json')
    namespace = case['namespace']
    # Tomislav-RetCtx: one application on the cluster at a time -- evict every other app's
    # campaign resources (e.g. a Social Network stack in dsb-sn) before deploying this one.
    for other in sorted({a['namespace'] for a in APPS.values()} - {namespace}):
        if namespace_exists(other):
            (directory / f'teardown-{other}').mkdir(exist_ok=True)
            teardown(other, directory / f'teardown-{other}')
    if not namespace_exists(namespace):
        import subprocess
        subprocess.run(['kubectl', 'create', 'namespace', namespace], check=True, capture_output=True)
    teardown(namespace, directory)
    manifest = directory / 'applied.yaml'
    manifest.write_text(yaml.safe_dump_all(documents, sort_keys=False))
    kube(namespace, 'apply', '-f', str(manifest), timeout=180)
    verify_deployment(case, directory)
    benchmark_storage.verify_documents(documents, namespace, directory / 'storage-verification.json')
    check_sdk_discovery(case, directory)
    if case.get('backend_tuning') and case.get('collector_profile') != 'sink':
        tune_elasticsearch(case, directory)
    check_initialized(case, directory)


# A bridge SDK reads its checkpoint configuration from its node's agent while its service starts, and waits for the
# agent if it is not up yet (runtime/plugins/otelcol/config_discovery.go); its service listens, and so is ready, only
# after that. Once the deployment is ready, every bridge service's log must show the fetched configuration.
DISCOVERY_OK, DISCOVERY_FAILED = 'Successfully fetched full config', 'Failed to fetch full config'


def sdk_states(namespace, variant, timeout=120):
    """Discovery outcome of every running bridge service pod (terminating pods excluded): ok, failed, or undecided if
    its SDK has logged neither line by the deadline."""
    deadline = time.monotonic() + timeout
    while True:
        pods = json.loads(kube(namespace, 'get', 'pods', '-l', f'retctx-e2e={variant}', '-o', 'json'))['items']
        states = {}
        for pod in pods:
            name = pod['metadata']['name']
            if '-service-' not in name or pod['metadata'].get('deletionTimestamp'):
                continue
            state = 'undecided'
            if pod['status'].get('phase') == 'Running':
                log = kube(namespace, 'logs', name, timeout=60)
                state = 'ok' if DISCOVERY_OK in log else ('failed' if DISCOVERY_FAILED in log else 'undecided')
            states[name] = state
        if 'undecided' not in states.values() or time.monotonic() > deadline:
            return states
        time.sleep(3)


def check_sdk_discovery(case, directory):
    if case['kind'] not in BRIDGES:
        return
    states = sdk_states(case['namespace'], case['variant'])
    write_json(directory / 'sdk-discovery.json', {'time': now(), 'services': states})
    bad = {name: state for name, state in states.items() if state != 'ok'}
    assert not bad, f'bridge SDKs without their configuration: {bad}'


def sdk_expected(case):
    """The checkpoint configuration every bridge SDK must run with: the agents' discovery map."""
    discovery = case.get('discovery') or app_of(case)['discovery']
    if 'cpd_min' in discovery:
        return {'cpd_min': discovery['cpd_min'], 'cpd_max': discovery['cpd_max']}
    return {'cpd': discovery['cpd'], 'cpd_min': 0, 'cpd_max': 0}


def check_sdk_config(case):
    """Before any load: every bridge SDK's latest metrics line (logged every second, with the configuration in
    force) must carry the agents' checkpoint configuration. This also covers pods replaced after the deployment."""
    if case['kind'] not in BRIDGES:
        return
    want = sdk_expected(case)
    pods = json.loads(kube(case['namespace'], 'get', 'pods', '-l', f'retctx-e2e={case["variant"]}', '-o', 'json'))['items']
    # The node agents carry BRIDGE_KIND too, but the SDK runs in the services (as in sdk_states).
    names = [p['metadata']['name'] for p in pods if '-service-' in p['metadata']['name']
             and not p['metadata'].get('deletionTimestamp')
             and any(e.get('name') == 'BRIDGE_KIND' for c in p['spec']['containers'] for e in c.get('env', []))]
    assert names, 'no bridge SDK pods'
    with ThreadPoolExecutor(max_workers=16) as pool:
        logs = dict(zip(names, pool.map(lambda n: kube(case['namespace'], 'logs', n, '--since=30s', timeout=60), names)))
    got = {name: {k: log_metrics(text).get('_processor_metrics', {}).get(k) for k in want} for name, text in logs.items()}
    bad = {name: values for name, values in got.items() if values != want}
    assert not bad, f'bridge SDKs without the agents\' configuration {want}: {bad}'


def run_load(case, *args, **kwargs):
    """Every load run (warm-ups, pre-fill, probes, measured points) goes through here."""
    check_sdk_config(case)
    return run_wrk(*args, **kwargs)


def collector_totals(snap):
    totals = {}
    for metrics in snap['collectors'].values():
        for name, value in metrics.items():
            if any(word in name for word in ('accepted_spans', 'refused_spans')):
                totals[name] = totals.get(name, 0.) + value
    return totals


def smoke_checks(case, point, after):
    kind = case['kind']
    profile = case.get('collector_profile', 'passthrough')
    totals = collector_totals(after)
    assert totals.get('otelcol_receiver_refused_spans_total', 0) == 0, totals
    pods = json.loads(kube(case['namespace'], 'get', 'pods', '-l', f'retctx-e2e={case["variant"]}', '-o', 'json'))['items']
    jaeger = next(p for p in pods if p['metadata']['name'].startswith('jaeger-'))
    services = json.loads(get_http(f"http://{jaeger['status']['podIP']}:16686/api/services")).get('data') or []
    if kind == 'nt':
        assert not any(app_of(case)['entry_trace_service'] in s or '_service_' in s for s in services), services
        assert totals.get('otelcol_receiver_accepted_spans_total', 0) == 0, totals
        return {'services': services, 'collector_totals': totals}
    assert totals.get('otelcol_receiver_accepted_spans_total', 0) > 0, totals
    if profile == 'sink':
        sdk = [m['_processor_metrics'] for name, m in after['sdk'].items()
               if '-service-' in name and '_processor_metrics' in m]
        assert sdk, 'no SDK metrics logged'
        summary = {'services': services, 'collector_totals': totals, 'stored_traces': 'none (nop exporter)',
                   'sdk_spans_sent': sum(m.get('spans_sent', 0) for m in sdk),
                   'sdk_spans_dropped': sum(m.get('spans_dropped', 0) for m in sdk)}
        assert summary['sdk_spans_sent'] > 0, summary
        assert summary['sdk_spans_dropped'] == 0, summary
        if kind in BRIDGES:
            rt = [m['BRIDGES_RT'] for m in after['sdk'].values() if 'BRIDGES_RT' in m]
            summary['reverse'] = {key: sum(m.get(key, 0) for m in rt)
                                  for key in ('leaf_rejects', 'checkpoints', 'received')}
        return summary
    traces = sample_traces(case, point)
    assert traces.get('data'), 'no stored smoke traces'
    sdk = [m['_processor_metrics'] for name, m in after['sdk'].items() if '-service-' in name and '_processor_metrics' in m]
    assert sdk, 'no SDK metrics logged'
    summary = {'services': services, 'collector_totals': totals, 'traces': len(traces['data']),
               'sdk_spans_sent': sum(m.get('spans_sent', 0) for m in sdk),
               'sdk_spans_dropped': sum(m.get('spans_dropped', 0) for m in sdk)}
    assert summary['sdk_spans_dropped'] == 0, summary
    if kind in BRIDGES and case.get('reverse_truss', 'on') == 'on':
        rt = [m['BRIDGES_RT'] for m in after['sdk'].values() if 'BRIDGES_RT' in m]
        summary['reverse'] = {key: sum(m.get(key, 0) for m in rt) for key in ('leaf_rejects', 'checkpoints', 'received')}
        assert all(v > 0 for v in summary['reverse'].values()), summary['reverse']
        returned = [t for trace in traces['data'] for span in trace['spans']
                    for t in retctx_wire.checkpoint_tags(span)]
        assert returned, 'no stored reverse-checkpoint payloads'
        summary['reverse_payloads_in_sample'] = len(returned)
    elif kind in BRIDGES:
        # Response path off: no reverse payloads should exist at all, and every childless
        # server span must be a checkpoint. Assert the absence rather than skip silently.
        returned = [t for trace in traces['data'] for span in trace['spans']
                    for t in retctx_wire.checkpoint_tags(span)]
        assert not returned, f'{len(returned)} reverse payloads with REVERSE_TRUSS=off'
        summary['reverse'] = 'off: no response-path propagation, no leaf rejection'
    if profile == 'admission' and kind in BRIDGES:
        # The priority processor logs hp/lp counters; all eight collectors must report them,
        # otherwise the pipeline silently fell back to plain batching.
        counters = [m['_processor_metrics'] for name, m in after['sdk'].items()
                    if name.startswith('otelcol-') and '_processor_metrics' in m]
        assert len(counters) == 8, len(counters)
        assert sum(m.get('hp_admitted', 0) for m in counters) > 0, counters
        assert sum(m.get('lp_admitted', 0) for m in counters) > 0, counters
        summary['priority'] = {key: sum(m.get(key, 0) for m in counters)
                               for key in ('hp_admitted', 'lp_admitted', 'hp_refused', 'lp_refused', 'gc_count')}
        assert summary['priority']['hp_refused'] == 0, summary['priority']
    return summary


# Tomislav-RetCtx (user 2026-11-05; database names upstream's since 2026-11-06): Social Network app 'snbd'. STATE_QUERIES record the data the app
# accumulates, at the end of the pre-fill, of every probe and of every ramp point, so a drift is measured rather than
# assumed: user-timeline documents (posts per document min/mean/max, average BSON size), posts and shortened URLs
# stored, used_memory of the three Redis caches that grow with posts.
STATE_MONGO = {
    'usertimeline-db': ('usertimeline',
                        'var t=db.getSiblingDB("user-timeline")["user-timeline"];var a=t.aggregate([{$project:{n:{$size:'
                        '{$ifNull:["$posts",[]]}}}},{$group:{_id:null,docs:{$sum:1},min:{$min:"$n"},mean:{$avg:"$n"},'
                        'max:{$max:"$n"}}}]).toArray();var s=t.stats();print(JSON.stringify({posts_per_doc:a[0]||null,'
                        'avg_obj_size:s.avgObjSize||0,data_bytes:s.size||0,indexes:t.getIndexes().map(function(i){'
                        'return i.name})}))'),
    'post-db': ('post', 'var t=db.getSiblingDB("post").post;print(JSON.stringify({count:t.count(),'
                        'indexes:t.getIndexes().map(function(i){return i.name})}))'),
    'urlshorten-db': ('urlshorten', 'var t=db.getSiblingDB("url-shorten")["url-shorten"];print(JSON.stringify({'
                      'count:t.count(),indexes:t.getIndexes().map(function(i){return i.name})}))'),
}
# Tomislav-RetCtx (2026-11-06): as upstream DeathStarBench, the social-graph, user-timeline and home-timeline caches are
# Redis and the user and post caches memcached (bash /dev/tcp sends memcached's stats command: its image has no client).
STATE_REDIS = ('hometimeline-cache', 'usertimeline-cache', 'social-cache')
STATE_MEMCACHED = ('post-cache', 'user-cache')
MEMCACHED_STATS = 'exec 3<>/dev/tcp/127.0.0.1/11211; printf "stats\\r\\nquit\\r\\n" >&3; cat <&3'


def app_state(case, path, strict=False):
    namespace, variant = case['namespace'], case['variant']
    pods = json.loads(kube(namespace, 'get', 'pods', '-l', f'retctx-e2e={variant}', '-o', 'json'))['items']
    by_base = {p['metadata']['name'].split('-' + variant + '-ctr')[0]: p['metadata']['name'] for p in pods}
    state = {'at': now(), 'errors': []}
    for base, (key, script) in STATE_MONGO.items():
        try:
            out = kube(namespace, 'exec', by_base[base], '--', 'mongo', '--quiet', '--eval', script, timeout=60)
            state[key] = json.loads(out.strip().splitlines()[-1])
        except Exception as exc:  # noqa: BLE001 - recorded; strict callers re-raise below
            state['errors'].append(f'{base}: {exc!r}')
    for base in STATE_REDIS:
        try:
            out = kube(namespace, 'exec', by_base[base], '--', 'redis-cli', 'INFO', 'all', timeout=60)
            fields = dict(line.strip().split(':', 1) for line in out.splitlines() if ':' in line)
            state.setdefault('redis_used_memory', {})[base] = int(fields['used_memory'])
            # Tomislav-RetCtx (2026-11-06): RDB snapshot activity, to line the ramp's bad points up with snapshots
            state.setdefault('redis_persistence', {})[base] = {
                k: int(fields[k]) for k in ('total_forks', 'latest_fork_usec', 'rdb_bgsave_in_progress',
                                            'rdb_last_bgsave_time_sec', 'rdb_changes_since_last_save',
                                            'rdb_last_save_time') if k in fields}
        except Exception as exc:  # noqa: BLE001
            state['errors'].append(f'{base}: {exc!r}')
    for base in STATE_MEMCACHED:
        try:
            out = kube(namespace, 'exec', by_base[base], '--', 'bash', '-c', MEMCACHED_STATS, timeout=60)
            stats = dict(line.split()[1:3] for line in out.splitlines() if line.startswith('STAT '))
            state.setdefault('memcached', {})[base] = {k: int(stats[k]) for k in ('bytes', 'curr_items', 'evictions', 'limit_maxbytes')}
        except Exception as exc:  # noqa: BLE001
            state['errors'].append(f'{base}: {exc!r}')
    write_json(path, state)
    # Tomislav-RetCtx (2026-11-06): only the user-timeline documents decide whether the pre-fill reached its target; a
    # cache statistic that cannot be read is recorded, not fatal.
    assert not (strict and any(e.startswith('usertimeline-db') for e in state['errors'])), state['errors']
    return state


def configure_redis(case, directory, save):
    """Tomislav-RetCtx (user 2026-11-06): sets the Redis caches' RDB snapshot schedule (CONFIG SET save; '' = no
    snapshots) right after the deploy, before seeding, and records what each cache reports afterwards."""
    namespace, variant = case['namespace'], case['variant']
    pods = json.loads(kube(namespace, 'get', 'pods', '-l', f'retctx-e2e={variant}', '-o', 'json'))['items']
    by_base = {p['metadata']['name'].split('-' + variant + '-ctr')[0]: p['metadata']['name'] for p in pods}
    applied = {'at': now(), 'requested_save': save, 'caches': {}}
    for base in STATE_REDIS:
        assert kube(namespace, 'exec', by_base[base], '--', 'redis-cli', 'CONFIG', 'SET', 'save', save,
                    timeout=60).strip() == 'OK', base
        out = kube(namespace, 'exec', by_base[base], '--', 'redis-cli', 'CONFIG', 'GET', 'save', timeout=60)
        applied['caches'][base] = out.strip().splitlines()[1:] or ['']
    write_json(directory / 'redis-config.json', applied)


def measure_point(case, point, rate, seconds, seed, plan, **extra):
    """One fixed-rate point measured like a ramp point (telemetry snapshot before and after, result.json)."""
    point.mkdir(parents=True)
    before = snapshot(case['namespace'], case['variant'], point / 'before')
    result = run_load(case, point, rate, seconds, seed, connections=connections_for(rate), app=app_name(case),
                           workload=plan.get('workload'))
    after = snapshot(case['namespace'], case['variant'], point / 'after')
    result['collector_deltas'], result['counter_resets'] = counter_deltas(before, after)
    result['snapshot_errors'] = before['errors'] + after['errors']
    result['restarts_changed'] = before['restarts'] != after['restarts']
    result['connection_cap'] = CONNECTION_CAP
    result.update(kind=case['kind'], case=case['name'], sample_ratio=case['sample_ratio'], **extra)
    write_json(point / 'result.json', result)
    return result


def prefill(case, directory, seed):
    """Tomislav-RetCtx (user 2026-11-05): bounded Social Network: ComposePost (the app's default compose-post.lua, whatever
    the plan's workload) at cfg['rate'] for users x posts_per_user x margin posts, then verify on the user-timeline
    documents that every posting user has exactly one document holding at least posts_per_user (the cap) posts; up to
    max_top_ups further fills of top_up_seconds if not. Raises if the steady state is not reached."""
    cfg = app_of(case)['prefill']
    seconds = math.ceil(cfg['users'] * cfg['posts_per_user'] * cfg['margin'] / cfg['rate'])
    fills = []
    for attempt in range(cfg['max_top_ups'] + 1):
        sub = directory / ('prefill' if attempt == 0 else f'prefill-topup-{attempt}')
        length = seconds if attempt == 0 else cfg['top_up_seconds']
        result = run_load(case, sub, cfg['rate'], length, seed + 900 + attempt, connections=connections_for(cfg['rate']),
                               app=app_name(case), workload=None)
        state = app_state(case, sub / 'app-state.json', strict=True)
        per_doc = state['usertimeline']['posts_per_doc'] or {}
        fills.append({'directory': sub.name, 'rate': cfg['rate'], 'seconds': length,
                      'completed_rps': result.get('completed_rps'), 'non_2xx_3xx': result.get('non_2xx_3xx'),
                      'socket_errors': result.get('socket_errors'), 'posts_per_doc': per_doc})
        if per_doc.get('docs') == cfg['users'] and per_doc.get('min', 0) >= cfg['posts_per_user']:
            write_json(directory / 'prefill.json', {'reached': True, 'config': cfg, 'fills': fills, 'at': now()})
            return fills
        assert per_doc.get('docs', 0) <= cfg['users'], f'prefill: duplicate timeline documents {per_doc}'
    write_json(directory / 'prefill.json', {'reached': False, 'config': cfg, 'fills': fills, 'at': now()})
    raise AssertionError(f'prefill: not every user reached {cfg["posts_per_user"]} posts: {fills[-1]}')


def probe(case, directory, plan, seed, tag):
    """Tomislav-RetCtx (user 2026-11-05): the fixed-rate probe point (plan['probe']) that opens ('pre') and closes
    ('post') every ramp: CPU per request at one sub-knee rate for every kind, and pre vs post = the drift check."""
    cfg = plan['probe']
    offset = {'pre': 1, 'post': 2}[tag]
    result = measure_point(case, directory / f'probe-{tag}', cfg['rate'], cfg['seconds'], seed + 500000 + offset, plan,
                           probe=tag)
    if app_of(case).get('prefill'):
        app_state(case, directory / f'probe-{tag}' / 'app-state.json')
    return result


def setup(case, directory, plan, seed, mode, state, status_path):
    """Deploy one case into directory and bring it to the measured state: deploy (verified), Redis snapshot schedule,
    then (run mode) the settle, the asserted warm-up and the prefill. Tomislav-RetCtx (2026-11-11): a function so that
    plan['fresh_points'] repeats it, unchanged, before every ramp point."""
    deploy(case, directory)
    if plan.get('redis_save') is not None:
        configure_redis(case, directory, plan['redis_save'])
    if mode == 'run':
        state.update(stage='warmup', updated=now()); write_json(status_path, state)
        # Tomislav-RetCtx (2026-10-30): a 20 s settle at 10 req/s before the asserted warm-up. The first
        # requests after a deploy hit cold paths (connection pools, first queries); on the R710 cluster the
        # Social Network's first ComposePosts exceeded their gRPC deadline (10 of 9,991 warm-up requests, all
        # in its first 2 s). Errors here are recorded in warmup-settle/result.json, not asserted; wrk2's
        # 10 s calibration can leave the settle without recorded samples (hotel at 65 ms mean latency),
        # which is not a failure either.
        try:
            run_load(case, directory / 'warmup-settle', 10, 20, seed, connections=plan['warmup_connections'],
                          app=app_name(case), workload=plan.get('workload'))
        except ValueError as exc:
            write_json(directory / 'warmup-settle' / 'unparsed.json', {'error': str(exc), 'at': now()})
        warm = run_load(case, directory / 'warmup', plan['warmup_rps'], plan['warmup_seconds'], seed,
                             connections=plan['warmup_connections'], app=app_name(case), workload=plan.get('workload'))
        assert warm['non_2xx_3xx'] == 0 and not any(warm['socket_errors'].values()), warm
        if case.get('backend_tuning') and case['kind'] != 'nt' \
                and case.get('collector_profile') != 'sink':
            time.sleep(15)  # first refresh of the fresh index
            verify_index(case, directory)
        if app_of(case).get('prefill'):
            state.update(stage='prefill', updated=now()); write_json(status_path, state)
            prefill(case, directory, seed)


def campaign(root, mode, skip_smoke=False):
    assert json.loads((root / 'image-build-status.json').read_text())['state'] == 'complete'
    plan = json.loads((root / 'plan.json').read_text())
    cases = json.loads((root / 'cases.json').read_text())
    check_sources(root)
    if mode == 'run':
        # Tomislav-RetCtx: --skip-smoke (user 2026-09-23): each case's deploy is still verified
        # (verify_deployment, check_initialized) before its warm-up; only the 10 rps smoke ramp is skipped.
        if skip_smoke:
            write_json(root / 'smoke-skipped.json', {'skipped': now(), 'reason': 'run --skip-smoke'})
        else:
            assert json.loads((root / 'smoke-complete.json').read_text())['passed']
        selected = cases
    else:
        selected = [c for c in cases if c['sample_ratio'] == 1]
    status_path = root / f'{mode}-status.json'
    # Tomislav-RetCtx: repetitions rotate the case order (as the real-work run does)
    # so no kind always runs first; each repetition uses its own workload seed.
    repetitions = 1 if mode == 'smoke' else int(plan.get('repetitions', 1))
    runs = 0
    for rep in range(repetitions):
        seed = plan['seeds'][rep]
        order = selected[rep % len(selected):] + selected[:rep % len(selected)]
        for case in order:
            name = case['name']
            directory = root / mode / f'{rep + 1:02d}-{name}'
            runs += 1
            if (directory / 'complete.json').exists():
                continue
            if directory.exists():
                directory.rename(directory.with_name(directory.name + '-interrupted-' + str(time.time_ns())))
            directory.mkdir(parents=True)
            state = {'state': 'running', 'mode': mode, 'repetition': rep + 1, 'case': name, 'kind': case['kind'],
                     'sample_ratio': case['sample_ratio'], 'stage': 'deploy', 'updated': now()}
            write_json(status_path, state)
            fresh = plan.get('fresh_points') if mode == 'run' else None
            if not fresh:
                setup(case, directory, plan, seed, mode, state, status_path)
                if mode == 'run' and plan.get('probe'):
                    state.update(stage='probe-pre', updated=now()); write_json(status_path, state)
                    probe(case, directory, plan, seed, 'pre')
            rates = [10] if mode == 'smoke' else plan['ramp_rates']
            # Tomislav-RetCtx (user 2026-09-24): every kind stops at ITS OWN plateau (plan['plateau_stop']) and then
            # gets adaptive repeat windows in its knee region (plan['knee_windows']); both absent = the fixed ramp.
            plateau = plan.get('plateau_stop') if mode == 'run' else None
            # Tomislav-RetCtx (user 2026-09-24): or N full ramps back to back in the one deployment
            # (plan['ramp_passes']): pass 1 climbs to the kind's plateau and fixes its grid, passes 2..N re-run exactly
            # that grid (same number of trials at every point), gap_seconds apart so the overloaded tail drains. Pass 1
            # is <case>/rate-*, pass k is <case>/pass-<kk>/rate-* (each laid out like a case directory).
            passes = plan.get('ramp_passes') if mode == 'run' else None
            assert not (passes and plan.get('knee_windows')), 'ramp_passes and knee_windows are alternatives'
            # Tomislav-RetCtx (user 2026-09-24, SN real-work: fresh databases, caches and seeding every pass): every
            # repetition is its own fresh deployment; repetition 1 fixes this kind's grid (its plateau stop), later
            # repetitions re-run exactly that grid, so every point has the same number of trials.
            if mode == 'run' and rep > 0 and plan.get('repeat_grid'):
                first = root / mode / f'01-{name}'
                assert (first / 'complete.json').exists(), f'repeat_grid: {first} not complete'
                rates = sorted(json.loads(f.read_text())['offered_rps'] for f in first.glob('rate-*/result.json'))
                assert rates, first
                plateau = None

            def climb(base, rates, seed, plateau, pass_no):
                best, flat, measured = 0.0, 0, []
                for rate in rates:
                    state.update(stage='measuring', offered_rps=rate, updated=now(), **({'pass': pass_no} if passes else {}))
                    write_json(status_path, state)
                    point = base / f'rate-{rate:05d}'
                    point.mkdir(parents=True)
                    before = snapshot(case['namespace'], case['variant'], point / 'before')
                    # Tomislav-RetCtx: a bursty generator is sized for its PEAK epoch rate so the
                    # connection pool never throttles a spike; smoke stays fixed-interval.
                    generator = None if mode == 'smoke' else plan.get('generator')
                    peak = rate * (generator or {}).get('peak_multiplier', 1.0)
                    connections = 10 if mode == 'smoke' else connections_for(peak)
                    result = run_load(case, point, rate, 30 if mode == 'smoke' else plan['seconds_per_rate'], seed,
                                           connections=connections, generator=generator, app=app_name(case),
                                           workload=plan.get('workload'))
                    after = snapshot(case['namespace'], case['variant'], point / 'after')
                    result['collector_deltas'], result['counter_resets'] = counter_deltas(before, after)
                    result['snapshot_errors'] = before['errors'] + after['errors']
                    result['restarts_changed'] = before['restarts'] != after['restarts']
                    result['connection_cap'] = CONNECTION_CAP
                    result.update(kind=case['kind'], case=name, sample_ratio=case['sample_ratio'], repetition=rep + 1,
                                  **({'pass': pass_no} if passes else {}))
                    write_json(point / 'result.json', result)
                    if mode == 'run' and app_of(case).get('prefill'):
                        app_state(case, point / 'app-state.json')
                    if mode == 'smoke':
                        assert result['non_2xx_3xx'] == 0 and not any(result['socket_errors'].values()), result
                        assert not result['snapshot_errors'], result['snapshot_errors']
                        if case.get('backend_tuning') and case['kind'] != 'nt' \
                                and case.get('collector_profile') != 'sink':
                            time.sleep(15)
                            verify_index(case, directory)
                        write_json(point / 'smoke-checks.json', smoke_checks(case, point, after))
                    elif case['kind'] != 'nt' and case.get('collector_profile') != 'sink' and plan.get('trace_capture', True):
                        capture_traces(case, point, result)
                    measured.append(result)
                    if plateau:
                        if result['completed_rps'] >= best * (1 + plateau['min_gain']):
                            best, flat = result['completed_rps'], 0
                        else:
                            flat += 1
                        if flat >= plateau['flat_points']:
                            write_json(base / 'plateau-stop.json', {'stopped_after': rate, 'best_delivered': best,
                                                                    'rule': plateau, 'at': now()})
                            break
                return measured

            # Tomislav-RetCtx: first_pass > 1 tops up an existing n=1 sweep (its ramp is pass 1): this root's case
            # directory holds pass first_pass, pass-kk the rest, and every pass keeps the seed of its pass number.
            first = (passes or {}).get('first_pass', 1)
            if fresh:
                # Tomislav-RetCtx (user 2026-11-11: "reset every single time and then run a warmup and then just the
                # main rate"): every point gets its own deployment in <case>/setup-<rate> (setup(): teardown of the
                # previous one, deploy, seeding, settle, warm-up, prefill), then fresh['warmup_seconds'] of wrk2 at the
                # point's own rate and connection count (setup-<rate>/point-warmup, not measured), then the point
                # itself exactly as climb() measures a ramp point (<case>/rate-<rate>, same seed for every point).
                # The plateau stop is applied across the points as in climb().
                measured, best, flat = [], 0.0, 0
                for rate in rates:
                    prep = directory / f'setup-{rate:05d}'
                    prep.mkdir()
                    state.update(stage='fresh-setup', offered_rps=rate, updated=now()); write_json(status_path, state)
                    setup(case, prep, plan, seed, mode, state, status_path)
                    state.update(stage='point-warmup', offered_rps=rate, updated=now()); write_json(status_path, state)
                    generator = plan.get('generator')
                    peak = rate * (generator or {}).get('peak_multiplier', 1.0)
                    run_load(case, prep / 'point-warmup', rate, fresh['warmup_seconds'], seed + 3000,
                                  connections=connections_for(peak), generator=generator, app=app_name(case),
                                  workload=plan.get('workload'))
                    if app_of(case).get('prefill'):
                        app_state(case, prep / 'point-warmup' / 'app-state.json')
                    result = climb(directory, [rate], seed, None, first)[0]
                    measured.append(result)
                    if plateau:
                        if result['completed_rps'] >= best * (1 + plateau['min_gain']):
                            best, flat = result['completed_rps'], 0
                        else:
                            flat += 1
                        if flat >= plateau['flat_points']:
                            write_json(directory / 'plateau-stop.json', {'stopped_after': rate, 'best_delivered': best,
                                                                         'rule': plateau, 'at': now()})
                            break
            else:
                measured = climb(directory, rates, seed + 1000 * (first - 1), plateau, first)
            points = len(measured)
            if passes:
                grid = [r['offered_rps'] for r in measured]
                for k in range(first + 1, first + passes['passes']):
                    state.update(stage='pass-gap', updated=now()); write_json(status_path, state)
                    time.sleep(passes['gap_seconds'])
                    points += len(climb(directory / f'pass-{k:02d}', grid, seed + 1000 * (k - 1), None, k))
                write_json(directory / 'ramp-passes.json', {'passes': passes['passes'], 'grid': grid, 'config': passes,
                                                            'pass_seeds': [seed + 1000 * (k - 1) for k in range(first, first + passes['passes'])],
                                                            'finished': now()})
            if mode == 'run' and plan.get('knee_windows') and measured:
                knee_windows(case, directory, plan, measured, seed, state, status_path)
            if mode == 'run' and plan.get('probe'):
                state.update(stage='probe-cooldown', updated=now()); write_json(status_path, state)
                time.sleep(plan['probe']['cooldown_seconds'])  # the ramp ended overloaded: let the backlog drain
                state.update(stage='probe-post', updated=now()); write_json(status_path, state)
                probe(case, directory, plan, seed, 'post')
            # Tomislav-RetCtx (user 2026-09-24): plan trace_capture False = no trace sampling in performance runs
            if mode == 'run' and case['kind'] != 'nt' and case.get('collector_profile') != 'sink' and plan.get('trace_capture', True):
                state.update(stage='settle-trace-samples', updated=now()); write_json(status_path, state)
                settle_trace_samples(case, directory)
            state.update(stage='capture-final', updated=now()); write_json(status_path, state)
            snapshot(case['namespace'], case['variant'], directory / 'final')
            if case.get('backend_tuning') and case['kind'] != 'nt' \
                    and case.get('collector_profile') != 'sink':
                backend_state(case, directory)
            if mode == 'run' and case['kind'] != 'nt' and case.get('collector_profile') != 'sink' and plan.get('trace_capture', True):
                capture_traces(case, directory)
            write_json(directory / 'complete.json', {'finished': now(), 'points': points, 'seed': seed, 'repetition': rep + 1,
                                                     'case': name, 'kind': case['kind'], 'sample_ratio': case['sample_ratio']})
    write_json(status_path, {'state': 'complete', 'updated': now(), 'runs': runs})
    write_json(root / f'{mode}-complete.json', {'passed': True, 'finished': now(), 'runs': runs})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('smoke', 'run'))
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--skip-smoke', action='store_true', help='run without a prior smoke (deploy checks still run)')
    args = parser.parse_args()
    root = args.out.resolve()
    try:
        campaign(root, args.mode, skip_smoke=args.skip_smoke)
    except Exception as error:
        write_json(root / f'{args.mode}-status.json', {'state': 'failed', 'mode': args.mode,
                                                        'updated': now(), 'error': repr(error)})
        raise
