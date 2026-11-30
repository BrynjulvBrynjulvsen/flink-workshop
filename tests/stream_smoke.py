"""Real continuously seeded Kafka + Flink checks, on a fresh isolated workshop."""
import json
import os
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = os.environ.get('WORKSHOP_URL', 'http://localhost:18088')


def api(path, body=None, expected=200):
    request = Request(BASE + '/api/demo/' + path, method='POST' if body is not None else 'GET',
                      data=json.dumps(body).encode() if body is not None else None,
                      headers={'Content-Type': 'application/json', 'X-Workshop-Action': '1', 'Origin': BASE})
    try:
        response = urlopen(request, timeout=180)
    except HTTPError as error:
        response = error
    value = json.load(response)
    assert response.status == expected, (response.status, value)
    return value


def until(label, predicate, seconds=150):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = predicate()
        if value:
            print('PASS:', label, flush=True)
            return value
        time.sleep(1)
    raise AssertionError(label)


assert api('seed/status')['running'] is False
assert api('solutions/filter')['inputCount'] == 0, 'Requires fresh topics; never resets automatically.'
api('seed/start', {'rate': 100000}, 400)
try:
    api('solutions/filter/run', {})
    api('solutions/windows/run', {})
    api('solutions/totals/run', {})
    first = api('seed/start', {'rate': 20})
    assert first['running']
    repeat = api('seed/start', {'rate': 20})
    assert first['runId'] == repeat['runId'], 'Repeated start must not create a second producer.'
    until('continuous filter output', lambda: api('solutions/filter')['recordCount'] > 10)
    until('windows close without fixture markers', lambda: api('solutions/windows')['recordCount'] >= 3)
    until('more than 1000 acknowledged orders', lambda: api('seed/status')['sent'] > 1050)
    state = api('solutions/filter')
    assert state['hasStream'] and state['inputCount'] > 1000 and len(state['input']) == 100
    api('fixtures/initial', {}, 409)
    slower = api('seed/start', {'rate': 1})
    assert slower['rate'] == 1 and slower['runId'] == first['runId']
    paused = api('seed/pause', {})
    assert not paused['running'] and not paused['error']
    count = paused['sent']
    time.sleep(2)
    assert api('seed/status')['sent'] == count
    assert api('solutions/filter')['inputCount'] == count
    until('all paid events reach filter', lambda: api('solutions/filter')['recordCount'] == count - count // 5)
    expected = {}
    for number in range(1, count + 1):
        if number % 5 == 0:
            continue
        region = ('Oslo', 'Bergen', 'Trondheim')[(number - 1) % 3]
        old_count, old_sum = expected.get(region, (0, 0))
        expected[region] = (old_count + 1, old_sum + 10 + (number % 20) * 5)
    def latest():
        return {r['region']: (r['order_count'], float(r['revenue'])) for r in api('solutions/totals')['latest']}
    until('complete upsert totals beyond bounded history', lambda: latest() == expected)
    # Reconstruct the observer in a restarted controller; never restart the generator automatically.
    import subprocess
    subprocess.run(['docker', 'compose', 'restart', 'demo-api'], check=True)
    def restarted():
        try:
            return not api('seed/status')['running'] and latest() == expected
        except Exception:
            return False
    until('controller restart stays paused and rebuilds latest keyed values', restarted)
    assert api('solutions/filter')['hasStream']
    api('fixtures/initial', {}, 409)
    api('seed/start', {'rate': 5})
    until('resume adds fresh input', lambda: api('solutions/filter')['inputCount'] > count)
    api('seed/pause', {})
    print('All continuous stream checks passed.', flush=True)
finally:
    api('seed/pause', {})
    for name in ('filter', 'windows', 'totals'):
        api('solutions/' + name + '/stop', {})
