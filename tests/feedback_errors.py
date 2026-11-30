"""Actual Flink failure routing against a test HTTP double, NOT evidence of model quality."""
import json
import os
import subprocess
import time
import uuid
from urllib.request import Request,urlopen

BASE=os.environ.get('WORKSHOP_URL','http://localhost:18089')
PROJECT=os.environ.get('COMPOSE_PROJECT_NAME','flink-workshop-check')
if PROJECT != 'flink-workshop-check':
    raise SystemExit('This fixture check is restricted to the dedicated flink-workshop-check project.')
def api(path,post=False):
    with urlopen(Request(BASE+'/api/demo/'+path,data=b'{}' if post else None,
        headers={'Content-Type':'application/json','X-Workshop-Action':'1'}),timeout=180) as response:
        return json.load(response)
def exec_code(code):
    return subprocess.check_output(['docker','compose','-p',PROJECT,'exec','-T','demo-api','python','-c',code],text=True)
def wait(event):
    end=time.monotonic()+60
    while time.monotonic()<end:
        rows=api('feedback/snapshot')['rows']
        match=next((r for r in rows if r['record']['event_id']==event and r['decision']),None)
        if match:return match
        time.sleep(1)
    raise AssertionError(event)
assert all(not j or j['detail']['state'] in ('FINISHED','FAILED','CANCELED') for j in api('feedback/snapshot')['jobs'].values()), 'Stop demo jobs first.'
try:
    # Fixed test-only endpoint, injected directly into the submission module; no public override API.
    exec_code("import server,feedback; feedback.model_check=lambda:{'digest':'test-http-double','promptHash':'test-http-double'}; feedback.MODEL='test-http-double'; feedback.ENDPOINT='http://inference-fixture:11434'; print(server.AI.run())")
    api('solutions/feedback/run',True)
    for comment, expected in [('TEST invalid response','output contract'),('TEST transport failure','HTTP 503'),('TEST after failure','circuit open')]:
        event='test-'+uuid.uuid4().hex
        value={'event_id':event,'fixture_id':'test-error','run_id':'test-errors','original_comment':comment,'emitted_at':'2026-11-30T12:00:00Z'}
        # Serialize through repr into Python code; it is never interpolated into shell syntax.
        code="import json; from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers='kafka:9092',api_version=(2,6,0)); p.send('customer-comments', "+repr(json.dumps(value).encode())+").get(timeout=15); p.close()"
        exec_code(code)
        row=wait(event)
        assert row['record']['status']=='error' and expected in row['record']['error'],row
        assert row['decision']['route']=='error' and row['decision']['feedback_text'] is None,row
        if comment=='TEST invalid response':assert 'unexpected' in row['record']['raw_response']
        print('PASS:',comment,'remains visible and routes to error',flush=True)
finally:
    api('feedback/stop',True); api('solutions/feedback/stop',True)
