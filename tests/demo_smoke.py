"""Real deck API test. Run on an empty, dedicated Compose project; never resets data."""
import json
import os
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = os.environ.get('WORKSHOP_URL', 'http://localhost:18088')


def api(path, method='GET', expected=200, headers=None):
    request = Request(BASE + '/api/demo/' + path, method=method,
                      data=b'{}' if method == 'POST' else None,
                      headers=headers if headers is not None else {
                          'Content-Type': 'application/json', 'X-Workshop-Action': '1', 'Origin': BASE})
    try:
        response = urlopen(request, timeout=180)
    except HTTPError as error:
        response = error
    value = json.load(response)
    assert response.status == expected, (response.status, value)
    return value


def until(name, fn):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        result = fn()
        if result:
            print('PASS:', name, flush=True)
            return result
        time.sleep(2)
    raise AssertionError(name)


def snapshot(solution):
    return api('solutions/' + solution)


def totals():
    return {r['region']: (r['order_count'], float(r['revenue'])) for r in snapshot('totals')['latest']}


with urlopen(BASE + '/api/flink/jobs', timeout=10) as response:
    existing_jobs = json.load(response)['jobs']
assert not [j for j in existing_jobs if j['state'] not in ('FINISHED', 'FAILED', 'CANCELED')], 'Requires no active jobs.'
assert not snapshot('filter')['input'], 'Requires empty input, never resets automatically.'
for solution in ('filter', 'windows', 'totals'):
    assert not snapshot(solution)['records'], 'Requires empty output topics.'
api('solutions/filter/run', 'POST', 403, {})
api('solutions/filter/run', 'POST', 403, {'Content-Type': 'application/json', 'X-Workshop-Action': '1', 'Origin': 'http://elsewhere.invalid'})
api('fixtures/unknown', 'POST', 409)
api('solutions/unknown/run', 'POST', 404)
try:
    result = api('solutions/filter/run', 'POST')
    print('Submitted filter:', result, flush=True)
    api('solutions/filter/run', 'POST', 409)
    api('fixtures/initial', 'POST')
    api('fixtures/initial', 'POST', 409)
    state = until('four actual filtered records', lambda: (s if s['recordCount'] == 4 else None) if (s := snapshot('filter')) else None)
    assert state['job']['jid'] == result['jobId'] and state['job']['state'] == 'RUNNING'
    assert {r['value']['order_id'] for r in state['records']} == {'o-1', 'o-2', 'o-3', 'o-4'}
    api('solutions/filter/stop', 'POST')
    api('solutions/windows/run', 'POST')
    time.sleep(3)
    assert snapshot('windows')['records'] == []
    api('fixtures/late', 'POST', 409)
    api('fixtures/advance', 'POST')
    state = until('two windows after advance', lambda: (s if s['recordCount'] == 2 else None) if (s := snapshot('windows')) else None)
    assert {(r['value']['region'], r['value']['order_count'], float(r['value']['revenue'])) for r in state['records']} == {('Oslo', 3, 200), ('Bergen', 1, 80)}
    api('fixtures/late', 'POST')
    time.sleep(3)
    assert snapshot('windows')['records'] == state['records']
    api('solutions/windows/stop', 'POST')
    result = api('solutions/totals/run', 'POST')
    until('latest upsert totals include late input', lambda: totals() == {'Oslo': (4, 1199), 'Bergen': (1, 80)})
    api('fixtures/recovery', 'POST', 409)
    after = time.time() * 1000
    until('checkpoint includes totals', lambda: (snapshot('totals')['checkpoints'].get('completed') or {}).get('trigger_timestamp', 0) > after)
    subprocess.run(['docker', 'compose', 'restart', 'taskmanager'], check=True)
    until('same job restored checkpoint', lambda: (s['job']['jid'] == result['jobId'] and s['job']['state'] == 'RUNNING' and s['checkpoints'].get('restored')) if (s := snapshot('totals')) else None)
    api('fixtures/recovery', 'POST')
    until('recovered Oslo total 1224', lambda: totals() == {'Oslo': (5, 1224), 'Bergen': (1, 80)})
    print('All real deck API checks passed.', flush=True)
finally:
    for solution in ('filter', 'windows', 'totals'):
        api('solutions/' + solution + '/stop', 'POST')
