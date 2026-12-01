"""Real Kafka -> Flink TaskManager -> host Ollama -> Flink SQL integration; never resets data."""
import json
import os
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = os.environ.get('WORKSHOP_URL', 'http://localhost:18089')
PROJECT = os.environ.get('COMPOSE_PROJECT_NAME', 'flink-workshop-check')


def api(path, method='GET', body=None, expected=200):
    request = Request(BASE + '/api/demo/' + path, method=method,
                      data=json.dumps(body or {}).encode() if method == 'POST' else None,
                      headers={'Content-Type':'application/json','X-Workshop-Action':'1','Origin':BASE})
    try:
        response = urlopen(request,timeout=180)
    except HTTPError as error:
        response = error
    result = json.load(response)
    assert response.status == expected, (path, response.status, result)
    return result


def until(label, fn, seconds=180):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        value=fn()
        if value:
            print('PASS:', label, flush=True)
            return value
        time.sleep(2)
    raise AssertionError(label)


def snap():
    return api('feedback/snapshot')


def complete(run_id, count):
    s=snap()
    for job in s['jobs'].values():
        assert not job or job['detail']['state'] != 'FAILED', job
    rows=[r for r in s['rows'] if r['record']['run_id']==run_id]
    return s if len({r['record']['event_id'] for r in rows if r['decision']})==count else None


initial=snap()
assert initial['inputCount']==0 and initial['outcomeCount']==0 and initial['decisionCount']==0, 'Dedicated empty feedback topics required.'
assert not initial['source']['running']
identity=api('feedback/model')
print('Real model:',identity,flush=True)
try:
    job=api('feedback/run-java','POST')['jobId']
    api('feedback/run-java','POST',expected=409)
    api('solutions/feedback/run','POST')
    source=api('feedback/source/start','POST',{'rate':1,'mode':'once','seed':42,'size':12})
    same=api('feedback/source/start','POST',{'rate':1,'mode':'once','seed':42,'size':12})
    assert same['runId']==source['runId'], 'Duplicate start must not spawn a second source.'
    api('feedback/source/start','POST',{'rate':20},expected=400)
    state=until('12 actual inference outcomes and matching SQL decisions',lambda:complete(source['runId'],12))
    assert state['jobs']['ai']['detail']['jid']==job
    assert state['jobs']['ai']['detail']['state']=='RUNNING'
    for row in state['rows']:
        v,d=row['record'],row['decision']
        assert v['model_digest']==identity['digest'] and v['prompt_hash']==identity['promptHash']
        assert v['status']=='ok', v
        assert v['raw_response'] and v['attempt_id']
        expected_route='feedback' if v['relevant'] else 'irrelevant'
        expected_text=(v['sanitized_text'] if v['inappropriate'] else v['original_comment']) if v['relevant'] else None
        assert d['route']==expected_route and d['feedback_text']==expected_text, row
        assert d['inappropriate']==v['inappropriate'], row
    print('Observed model disagreements (not a test failure):',json.dumps([
        {'fixture':r['record']['fixture_id'],'differences':r['differences']} for r in state['rows'] if r['differences']]),flush=True)
    # Job vertices must have actual TaskManager assignments, not just a successful REST submission.
    code="import json,urllib.request; j=json.load(urllib.request.urlopen('http://jobmanager:8081/jobs/"+job+"')); print(json.dumps([json.load(urllib.request.urlopen('http://jobmanager:8081/jobs/"+job+"/vertices/'+v['id'])) for v in j['vertices']]))"
    details=json.loads(subprocess.check_output(['docker','compose','-p',PROJECT,'exec','-T','demo-api','python','-c',code]))
    assert any(s.get('taskmanager-id') for v in details for s in v.get('subtasks',[])), details
    print('PASS: operators assigned to real TaskManager',flush=True)
    api('feedback/source/pause','POST')
    sent=snap()['inputCount']; time.sleep(2); assert snap()['inputCount']==sent
    after=time.time()*1000
    until('completed inference checkpoint',lambda: (snap()['jobs']['ai']['checkpoints'].get('completed') or {}).get('trigger_timestamp',0)>after)
    subprocess.run(['docker','compose','-p',PROJECT,'restart','taskmanager'],check=True)
    until('same inference job restored checkpoint',lambda: (s['jobs']['ai']['detail']['jid']==job and s['jobs']['ai']['detail']['state']=='RUNNING' and s['jobs']['ai']['checkpoints'].get('restored')) if (s:=snap()) else None)
    source2=api('feedback/source/start','POST',{'rate':5,'mode':'once','seed':42,'size':12})
    assert source2['runId'] != source['runId']
    state=until('new shuffled pass after recovery',lambda:complete(source2['runId'],12))
    a=[r['value']['fixture_id'] for r in state['input'] if r['value']['run_id']==source['runId']]
    b=[r['value']['fixture_id'] for r in state['input'] if r['value']['run_id']==source2['runId']]
    assert a==b and len(a)==12
    assert all('expected' not in r['value'] and 'inappropriate' not in r['value'] for r in state['input'])
    print('PASS: repeatable shuffle, unique events, no evaluation labels in input',flush=True)
finally:
    api('feedback/source/pause','POST')
    api('feedback/stop','POST')
    api('solutions/feedback/stop','POST')
print('Real feedback pipeline checks passed; semantic model mistakes remain visible.',flush=True)
