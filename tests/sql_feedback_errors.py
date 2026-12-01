"""Real SQL jobs against an HTTP test double. No claims about model quality."""
import json
import uuid
from sql_feedback_smoke import api, compose, until, flink, PROJECT

assert PROJECT != 'flink-workshop'


def execute(code):
    return compose('exec', '-T', 'demo-api', 'python', '-c', code)


def send(comment):
    event = 'sql-error-test-' + uuid.uuid4().hex
    value = {'event_id': event, 'fixture_id': 'test-error', 'run_id': 'sql-errors',
             'original_comment': comment, 'emitted_at': '2026-11-30T12:00:00Z'}
    execute("import json; from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers='kafka:9092',api_version=(2,6,0)); p.send('customer-comments', "
            + repr(json.dumps(value).encode()) + ").get(timeout=15); p.close()")
    return event


initial = api('feedback/snapshot')
assert not initial['source']['running']
assert all(not j or j['detail']['state'] in ('FAILED', 'CANCELED', 'FINISHED') for j in initial['jobs'].values())
try:
    # Fixed test endpoint; the public API never accepts a URL or supplied SQL.
    result = execute("import server,feedback,sql_inference,json; feedback.model_check=lambda:{'digest':'test-http-double'}; feedback.MODEL='test-http-double'; feedback.ENDPOINT='http://inference-fixture:11434'; print(json.dumps(sql_inference.run(server.AI,server.statement)))")
    job = json.loads(result)['jobId']
    api('solutions/feedback/run', True)
    event = send('TEST invalid response')
    def invalid():
        return next((r for r in api('feedback/snapshot')['rows'] if r['record']['event_id'] == event and r['decision']), None)
    row = until('malformed model output reaches SQL error route', invalid)
    assert row['record']['status'] == 'error' and 'unexpected' in row['record']['raw_response'], row
    assert row['decision']['route'] == 'error' and row['decision']['feedback_text'] is None
    raw = api('feedback/inspect')['predictions']
    assert any(r['value']['event_id'] == event and 'unexpected' in r['value']['raw_response'] for r in raw['records'])
    print('PASS: malformed raw text was retained before SQL validation', flush=True)
    event = send('TEST transport failure')
    until('HTTP 503 leaves SQL inference FAILED', lambda: flink('jobs/' + job)['state'] == 'FAILED')
    failure = api('feedback/snapshot')['jobs']['ai']
    assert failure['detail']['jid'] == job and failure['exceptions'], failure
    assert '503' in json.dumps(failure['exceptions']), failure
    assert not any(r['record']['event_id'] == event for r in api('feedback/snapshot')['rows'])
    print('PASS: provider failure is exposed as a failed job, not invented as a successful row', flush=True)
finally:
    api('feedback/stop', True)
    api('solutions/feedback/stop', True)
