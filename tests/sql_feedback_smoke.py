"""Real ML_PREDICT -> host Ollama -> Kafka -> SQL validation/routing on Flink 2.3."""
import json
import os
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = os.environ.get('WORKSHOP_URL', 'http://localhost:18090')
PROJECT = os.environ.get('COMPOSE_PROJECT_NAME', 'flink-workshop-upgrade')
assert PROJECT != 'flink-workshop', 'Use a dedicated validation stack.'


def api(path, post=False, body=None, expected=200):
    req = Request(BASE + '/api/demo/' + path, data=json.dumps(body or {}).encode() if post else None,
                  headers={'Content-Type': 'application/json', 'X-Workshop-Action': '1'})
    try:
        response = urlopen(req, timeout=180)
    except HTTPError as error:
        response = error
    value = json.load(response)
    assert response.status == expected, value
    return value


def until(label, check, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = check()
        if value:
            print('PASS:', label, flush=True)
            return value
        time.sleep(2)
    raise AssertionError(label)


def compose(*args):
    return subprocess.check_output(['docker', 'compose', '-p', PROJECT, *args], text=True)


def flink(path):
    return json.loads(compose('exec', '-T', 'jobmanager', 'wget', '-qO-', 'http://localhost:8081/' + path))


def snap():
    value = api('feedback/snapshot')
    assert all(not j or j['detail']['state'] != 'FAILED' for j in value['jobs'].values()), value['jobs']
    return value


def main():
    initial = snap()
    assert not initial['source']['running']
    assert all(not j or j['detail']['state'] in ('FAILED', 'CANCELED', 'FINISHED') for j in initial['jobs'].values())
    identity = api('feedback/model')
    try:
        job = api('feedback/run', True)
        api('feedback/run', True, expected=409)
        api('feedback/run-java', True, expected=409)
        api('solutions/feedback/run', True)
        source = api('feedback/source/start', True, {'rate': 1, 'mode': 'once', 'seed': 42, 'size': 12})
        def completed():
            rows = [r for r in snap()['rows'] if r['record']['run_id'] == source['runId'] and r['decision']]
            return rows if len({r['record']['event_id'] for r in rows}) == 12 else None
        rows = until('12 real SQL model predictions and decisions', completed)
        for row in rows:
            v, d = row['record'], row['decision']
            assert v['inference_mode'] == 'ml_predict' and v['model_digest'] == identity['digest'], v
            assert v['prompt_hash'] == job['promptHash'] != identity['promptHash'], v
            assert v['raw_response'] and v['attempt_id'], v
            assert v['latency_ms'] is None, 'Do not fabricate provider latency.'
            expected_route = 'error' if v['status'] != 'ok' else 'feedback' if v['relevant'] else 'irrelevant'
            expected_text = (v['sanitized_text'] if v['inappropriate'] else v['original_comment']) if expected_route == 'feedback' else None
            assert d['route'] == expected_route and d['feedback_text'] == expected_text, row
        assert any(r['record']['status'] == 'ok' for r in rows), rows
        print('Observed model disagreements:', json.dumps([{'fixture': r['record']['fixture_id'], 'differences': r['differences']}
              for r in rows if r['differences']]), flush=True)
        for key in ('ai', 'ai-validate', 'feedback'):
            detail = snap()['jobs'][key]['detail']
            assert detail['state'] == 'RUNNING'
            for vertex in detail['vertices']:
                tasks = flink(f"jobs/{detail['jid']}/vertices/{vertex['id']}")['subtasks']
                assert tasks and all(t.get('taskmanager-id') for t in tasks), tasks
        print('PASS: all three SQL jobs execute in actual TaskManagers', flush=True)
        api('feedback/source/pause', True)
        after = time.time() * 1000
        until('SQL inference checkpoint', lambda: (snap()['jobs']['ai']['checkpoints'].get('completed') or {}).get('trigger_timestamp', 0) > after)
        compose('restart', 'taskmanager')
        until('SQL inference fails visibly without automatic retries', lambda: flink('jobs/' + job['jobId'])['state'] == 'FAILED')
        failed = api('feedback/snapshot')['jobs']['ai']
        assert failed['exceptions'], failed
        api('feedback/stop', True)
        job = api('feedback/run', True)
        source2 = api('feedback/source/start', True, {'rate': 1, 'mode': 'once', 'seed': 43, 'size': 12})
        source = source2
        until('new inference after explicit resubmission', completed)
    finally:
        api('feedback/source/pause', True)
        api('feedback/stop', True)
        api('solutions/feedback/stop', True)
    print('Real SQL feedback checks passed; model quality is observed, not asserted perfect.', flush=True)


if __name__ == '__main__':
    main()
