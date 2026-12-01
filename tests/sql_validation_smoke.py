"""Deterministic SQL contract regression on real Kafka/Flink; no model calls."""
import json
import os
import subprocess
import uuid
from sql_feedback_smoke import api, compose, until, flink, PROJECT

assert PROJECT != 'flink-workshop', 'Use an isolated test stack.'
base = {'reason': 'Unrelated observation.', 'relevant': False,
        'inappropriate': False, 'category': 'other', 'sanitized_text': None}
cases = [
    ('explicit-null', base, 'irrelevant'),
    ('missing-text', {k: v for k, v in base.items() if k != 'sanitized_text'}, 'error'),
    ('string-null', {**base, 'sanitized_text': 'null'}, 'error'),
    ('object-text', {**base, 'sanitized_text': {}}, 'error'),
    ('array-text', {**base, 'sanitized_text': []}, 'error'),
    ('numeric-text', {**base, 'sanitized_text': 123}, 'error'),
    ('irrelevant-with-text', {**base, 'sanitized_text': 'Invented feedback'}, 'error'),
    ('relevant-null', {**base, 'relevant': True}, 'error'),
    ('relevant-missing', {k: v for k, v in {**base, 'relevant': True}.items() if k != 'sanitized_text'}, 'error'),
    ('relevant-blank', {**base, 'relevant': True, 'sanitized_text': '  '}, 'error'),
    ('appropriate-feedback', {**base, 'relevant': True, 'sanitized_text': 'Useful original feedback.'}, 'feedback'),
    ('rewritten-feedback', {**base, 'relevant': True, 'inappropriate': True, 'sanitized_text': 'Neutral rewrite.'}, 'feedback'),
    ('missing-flag', {k: v for k, v in base.items() if k != 'relevant'}, 'error'),
    ('invalid-category', {**base, 'category': 'invalid'}, 'error'),
    ('malformed-json', '{invalid', 'error'),
]
initial = api('feedback/snapshot')
assert not initial['source']['running']
assert all(not j or j['detail']['state'] in ('CANCELED', 'FAILED', 'FINISHED') for j in initial['jobs'].values())
run_id = uuid.uuid4().hex
expected = {}
records = []
for name, response, route in cases:
    event = run_id + '-' + name
    expected[event] = route
    records.append({'event_id': event, 'fixture_id': name, 'run_id': run_id,
                    'original_comment': 'Useful original feedback.', 'emitted_at': '2026-11-30T12:00:00Z',
                    'attempt_id': str(uuid.uuid4()), 'model': 'test-validation',
                    'model_digest': 'test-validation', 'prompt_hash': 'test-validation',
                    'raw_response': response if isinstance(response, str) else json.dumps(response),
                    'error': None, 'http_status_code': None})
try:
    result = subprocess.run(['./scripts/sql.sh', 'sql/solutions/06-validate.sql'],
                            env={**os.environ, 'COMPOSE_PROJECT_NAME': PROJECT},
                            text=True, capture_output=True, timeout=120)
    assert result.returncode == 0 and '[ERROR]' not in result.stdout, result.stdout + result.stderr
    api('solutions/feedback/run', True)
    code = ("import json; from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers='kafka:9092',api_version=(2,6,0)); "
            "records=json.loads(" + repr(json.dumps(records)) + "); "
            "[p.send('feedback-predictions',json.dumps(r).encode()).get(timeout=15) for r in records]; p.close()")
    compose('exec', '-T', 'demo-api', 'python', '-c', code)
    def complete():
        rows = [r for r in api('feedback/snapshot')['rows'] if r['record']['run_id'] == run_id and r['decision']]
        return rows if len({r['record']['event_id'] for r in rows}) == len(cases) else None
    rows = until('all deterministic predictions validated and routed', complete)
    for row in rows:
        v, d = row['record'], row['decision']
        route = expected[v['event_id']]
        assert v['status'] == ('error' if route == 'error' else 'ok') and d['route'] == route, row
        if route != 'feedback':
            assert d['feedback_text'] is None, row
        else:
            assert d['feedback_text'] == (v['sanitized_text'] if v['inappropriate'] else v['original_comment']), row
        assert v['raw_response'] == next(r['raw_response'] for r in records if r['event_id'] == v['event_id'])
    state = api('feedback/snapshot')
    assert state['inputCount'] == initial['inputCount'], 'Validation must not create model input.'
    assert state['jobs']['ai'] is None, 'No inference job should be running.'
    for key in ('ai-validate', 'feedback'):
        detail = state['jobs'][key]['detail']
        for vertex in detail['vertices']:
            tasks = flink(f"jobs/{detail['jid']}/vertices/{vertex['id']}")['subtasks']
            assert tasks and all(t.get('taskmanager-id') for t in tasks), tasks
    print(f'PASS: {len(cases)} SQL validation cases on actual TaskManagers, raw text preserved, no model calls.', flush=True)
finally:
    api('feedback/stop', True)
    api('solutions/feedback/stop', True)
