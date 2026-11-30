"""Real Kafka + standalone Flink verification. Requires fresh input; never resets data."""
import json
import re
import subprocess
import time


def run(*args, timeout=120, check=True):
    result = subprocess.run(args, text=True, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'{args}: {result.stdout}\n{result.stderr}')
    return result


def compose(*args, **kwargs):
    return run('docker', 'compose', *args, **kwargs)


def api(path):
    return json.loads(compose('exec', '-T', 'jobmanager', 'wget', '-qO-',
                             'http://localhost:8081/' + path).stdout)


def until(description, predicate, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = predicate()
        if result:
            print('PASS:', description, flush=True)
            return result
        time.sleep(2)
    raise AssertionError('Timed out: ' + description)


def records(topic):
    result = compose('exec', '-T', 'kafka', 'kafka-console-consumer',
                     '--bootstrap-server', 'kafka:9092', '--topic', topic,
                     '--partition', '0', '--offset', 'earliest', '--timeout-ms', '2000', check=False, timeout=20)
    if result.returncode and 'TimeoutException' not in result.stderr:
        raise RuntimeError(result.stderr)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def send(name):
    result = run('./scripts/send.sh', name)
    print(result.stdout.strip(), flush=True)


def submit(name):
    result = run('./scripts/sql.sh', 'sql/solutions/' + name, timeout=180)
    match = re.search(r'Job ID: ([0-9a-f]{32})', result.stdout)
    if not match or '[ERROR]' in result.stdout:
        raise AssertionError(result.stdout + result.stderr)
    job = match[1]
    active.append(job)
    until(name + ' RUNNING on cluster', lambda: api('jobs/' + job)['state'] == 'RUNNING')
    detail = api('jobs/' + job)
    for vertex in detail['vertices']:
        tasks = api(f"jobs/{job}/vertices/{vertex['id']}")['subtasks']
        assert tasks and all(t.get('taskmanager-id') for t in tasks), tasks
    return job


def cancel(job):
    compose('exec', '-T', 'jobmanager', '/opt/flink/bin/flink', 'cancel', job)
    until('job canceled', lambda: api('jobs/' + job)['state'] == 'CANCELED')
    active.remove(job)


def latest_totals():
    return {r['region']: (r['order_count'], float(r['revenue'])) for r in records('region-totals')}


active = []
overview = api('overview')
assert overview['taskmanagers'] >= 1 and overview['slots-total'] >= 4, overview
running = [j for j in api('jobs/overview')['jobs'] if j['state'] not in ('FINISHED', 'CANCELED', 'FAILED')]
assert not running, 'Smoke test requires no active jobs; cancel them explicitly first.'
for topic in ('orders', 'paid-orders', 'revenue-windows', 'region-totals'):
    offsets = compose('exec', '-T', 'kafka', 'kafka-get-offsets', '--bootstrap-server',
                      'kafka:9092', '--topic', topic, '--time', '-1').stdout.strip().splitlines()
    assert offsets and all(line.endswith(':0') for line in offsets), f'{topic} must be empty; reset explicitly.'
print('Cluster baseline:', json.dumps(overview), flush=True)
try:
    job = submit('01-filter.sql')
    send('initial')
    rows = until('four paid outputs', lambda: (r if len(r) >= 4 else False) if (r := records('paid-orders')) else False)
    assert {(r['order_id'], float(r['amount'])) for r in rows} == {('o-1', 120), ('o-2', 80), ('o-3', 50), ('o-4', 30)}, rows
    cancel(job)

    job = submit('02-windows.sql')
    time.sleep(3)
    assert not records('revenue-windows'), 'Window should wait for event-time progress.'
    print('PASS: no completed window before advancing event time', flush=True)
    send('advance')
    rows = until('two completed windows', lambda: (r if len(r) >= 2 else False) if (r := records('revenue-windows')) else False)
    assert len(rows) == 2, rows
    assert {(r['region'], r['order_count'], float(r['revenue'])) for r in rows} == {('Oslo', 3, 200), ('Bergen', 1, 80)}, rows
    assert all(r['window_start'].startswith('2026-01-01T12:00:00') and r['window_end'].startswith('2026-01-01T12:00:10') for r in rows), rows
    send('late')
    time.sleep(3)
    assert records('revenue-windows') == rows, 'Late input must not revise a finalized window.'
    print('PASS: finalized window excludes late input', flush=True)
    cancel(job)

    job = submit('03-totals.sql')
    until('upsert totals include late order', lambda: latest_totals() == {'Oslo': (4, 1199), 'Bergen': (1, 80)})
    checkpoint_after = int(time.time() * 1000)
    def completed():
        cp = api(f'jobs/{job}/checkpoints').get('latest', {}).get('completed')
        return cp if cp and cp['trigger_timestamp'] >= checkpoint_after else False
    cp = until('completed checkpoint after totals', completed)
    print('Checkpoint before worker restart:', cp['id'], flush=True)
    compose('restart', 'taskmanager')
    def recovered():
        detail = api(f'jobs/{job}/checkpoints')
        restored = detail.get('latest', {}).get('restored')
        return restored if restored and restored['id'] >= cp['id'] and api('jobs/' + job)['state'] == 'RUNNING' else False
    restored = until('same job restored a completed checkpoint', recovered)
    print('Restored checkpoint:', json.dumps(restored), flush=True)
    send('recovery')
    until('recovered state continues to Oslo 1224', lambda: latest_totals() == {'Oslo': (5, 1224), 'Bergen': (1, 80)})
    cancel(job)
    print('All real-cluster checks passed. Fixtures remain in Kafka; reset before a workshop.', flush=True)
finally:
    for job in active.copy():
        compose('exec', '-T', 'jobmanager', '/opt/flink/bin/flink', 'cancel', job, check=False)
