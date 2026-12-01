"""Fixed Flink artifact submission and auditable feedback observations."""
import hashlib
import json
import os
import statistics
import time
import uuid
from pathlib import Path
from urllib.request import Request, urlopen
from comments import COMMENTS, CORPUS
from observation import READERS

ROOT = Path('/workspace')
MODEL_DIR = ROOT / 'models/customer-feedback'
EXPECTED = json.loads((ROOT / 'data/comments/expectations.json').read_text())
ENDPOINT = os.environ.get('OLLAMA_URL', 'http://host.docker.internal:11434').rstrip('/')
MODEL = os.environ.get('OLLAMA_MODEL', 'flink-feedback:v1')
TERMINAL = {'FINISHED', 'FAILED', 'CANCELED'}


def ollama(path, body=None, timeout=15):
    with urlopen(Request(ENDPOINT + '/api/' + path,
                         data=None if body is None else json.dumps(body).encode(),
                         headers={'Content-Type': 'application/json'}), timeout=timeout) as response:
        return json.load(response)


def model_check():
    item = next((m for m in ollama('tags')['models'] if m['name'] == MODEL), None)
    if not item:
        raise ValueError(f'Model {MODEL} is missing. Create it with ollama create using the workshop Modelfile.')
    installed = ollama('show', {'model': MODEL})
    text = (MODEL_DIR / 'Modelfile').read_text()
    prompt = text.split('SYSTEM """', 1)[1].split('"""', 1)[0].strip()
    messages = [{'role': line.split(' ', 2)[1], 'content': line.split(' ', 2)[2]}
                for line in text.splitlines() if line.startswith('MESSAGE ')]
    actual = [{'role': m['role'], 'content': m['content']} for m in installed.get('messages', [])]
    if installed.get('system', '').strip() != prompt or actual != messages:
        raise ValueError('Installed model prompt differs from the checked-in Modelfile. Recreate the model before running.')
    # Hash the effective configuration, including schema, rather than trusting a mutable tag.
    identity = json.dumps({'system': installed.get('system'), 'messages': actual,
                           'parameters': installed.get('parameters'),
                           'schema': (MODEL_DIR / 'response.schema.json').read_text()}, sort_keys=True)
    return {'model': MODEL, 'digest': item['digest'], 'promptHash': hashlib.sha256(identity.encode()).hexdigest(),
            'endpoint': ENDPOINT, 'message': 'Model available; installed prompt matches the repository.'}


def warm():
    identity = model_check()
    ollama('chat', {'model': MODEL, 'stream': False, 'keep_alive': '10m', 'messages': []}, timeout=90)
    return {**identity, 'message': 'Model warmed; no Kafka events were produced.'}


class Feedback:
    def __init__(self, http, wait_for, jobs):
        self.http, self.wait_for, self.jobs = http, wait_for, jobs

    def run(self):
        if self.active_inference():
            raise ValueError('Inference is already active. Stop it before rerunning.')
        if self.http('/overview')['slots-available'] < 1:
            raise ValueError('No free Flink slots. Stop an earlier solution first.')
        identity = model_check()
        boundary = uuid.uuid4().hex
        data = (f'--{boundary}\r\nContent-Disposition: form-data; name="jarfile"; filename="feedback.jar"\r\n'
                'Content-Type: application/java-archive\r\n\r\n').encode()
        data += Path('/app/feedback.jar').read_bytes() + f'\r\n--{boundary}--\r\n'.encode()
        request = Request('http://jobmanager:8081/jars/upload', data=data,
                          headers={'Content-Type': 'multipart/form-data; boundary=' + boundary})
        with urlopen(request, timeout=30) as response:
            jar_id = json.load(response)['filename'].split('/')[-1]
        try:
            result = self.http('/jars/' + jar_id + '/run', 'POST', {
                'entryClass': 'workshop.FeedbackJob', 'parallelism': 1,
                'programArgsList': ['--endpoint', ENDPOINT, '--model', MODEL,
                    '--digest', identity['digest'], '--promptHash', identity['promptHash'],
                    '--schema', (MODEL_DIR / 'response.schema.json').read_text()]})
            job_id = result['jobid']
            def running():
                state = self.http('/jobs/' + job_id)['state']
                if state in TERMINAL:
                    raise RuntimeError(f'Inference job {state}; inspect Flink exceptions before retrying.')
                return state == 'RUNNING'
            self.wait_for(running)
            return {'message': 'Async inference running on the local Flink TaskManager.', 'jobId': job_id}
        finally:
            self.http('/jars/' + jar_id, 'DELETE')

    def active_inference(self):
        return [j for kind in ('ai', 'ai-ml', 'ai-validate') for j in self.jobs(kind) if j['state'] not in TERMINAL]

    def stop(self):
        active = self.active_inference()
        for job in active:
            self.http('/jobs/' + job['jid'] + '?mode=cancel', 'PATCH')
            self.wait_for(lambda: self.http('/jobs/' + job['jid'])['state'] in TERMINAL)
        return {'message': f'Stopped {len(active)} inference job(s). Comment source and SQL have separate controls.'}

    def snapshot(self):
        inputs = READERS['customer-comments'].snapshot()
        outcomes = READERS['enriched-comments'].snapshot()
        decisions = READERS['feedback-decisions'].snapshot()
        decision_by_attempt = {r['value']['attempt_id']: r['value'] for r in decisions['records'] if r['value']}
        rows = []
        for record in reversed(outcomes['records']):
            value = record['value']
            if not value:
                continue
            expected = EXPECTED.get(value['fixture_id'], {})
            differences = []
            if value['status'] == 'ok':
                for key, label in expected.items():
                    if value.get(key) != label:
                        differences.append(f'{key}: model {value.get(key)}, expected {label}')
                if value.get('relevant') and not value.get('inappropriate') and value.get('sanitized_text') != value['original_comment']:
                    differences.append('Model rewrote appropriate text; SQL preserves the original.')
                if value.get('inappropriate') and value.get('relevant') and value.get('sanitized_text', '').strip() == value['original_comment'].strip():
                    differences.append('Flagged language was not rewritten.')
            rows.append({'record': value, 'offset': record['offset'], 'expected': expected,
                         'differences': differences, 'decision': decision_by_attempt.get(value['attempt_id'])})
        jobs = {}
        for kind in ('ai', 'ai-validate', 'feedback'):
            matches = self.jobs(kind) + (self.jobs('ai-ml') if kind == 'ai' else [])
            matches = sorted(matches, key=lambda j: (j['state'] not in TERMINAL, j['start-time']), reverse=True)
            if matches:
                job = matches[0]
                jobs[kind] = {'detail': self.http('/jobs/' + job['jid']),
                              'checkpoints': self.http('/jobs/' + job['jid'] + '/checkpoints').get('latest', {}),
                              'exceptions': self.http('/jobs/' + job['jid'] + '/exceptions') if job['state'] in ('FAILED', 'RESTARTING') else None}
            else:
                jobs[kind] = None
        durations = [r['record']['latency_ms'] for r in rows if r['record']['status'] == 'ok' and r['record'].get('latency_ms') is not None]
        return {'sampledAt': time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime()), 'jobs': jobs,
                'source': COMMENTS.status(), 'inputCount': inputs['count'], 'outcomeCount': outcomes['count'],
                'decisionCount': decisions['count'], 'input': inputs['records'], 'rows': rows,
                'medianLatencyMs': statistics.median(durations) if durations else None,
                'sampleDisagreements': sum(bool(r['differences']) for r in rows),
                'sampleErrors': sum(r['record']['status'] != 'ok' for r in rows),
                'corpusSize': len(CORPUS), 'model': MODEL}

    def inspect(self):
        from sql_inference import files
        return {**files(ENDPOINT, MODEL),
                'predictions': READERS['feedback-predictions'].snapshot(),
                'modelfile': (MODEL_DIR / 'Modelfile').read_text(),
                'schema': json.loads((MODEL_DIR / 'response.schema.json').read_text()),
                'java': (ROOT / 'flink-ai/src/main/java/workshop/FeedbackJob.java').read_text(),
                'sql': (ROOT / 'sql/solutions/04-feedback.sql').read_text(),
                'setup': (ROOT / 'sql/04-feedback-tables.sql').read_text()}
