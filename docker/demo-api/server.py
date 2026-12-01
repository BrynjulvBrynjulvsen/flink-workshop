"""Small, allowlisted workshop controller. No shell, Docker socket or arbitrary SQL API."""
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from kafka import KafkaProducer
from observation import READERS
from seeder import SEEDER
from comments import COMMENTS
from feedback import Feedback, model_check, warm
from sql_inference import statements, run as run_ml

ROOT = Path('/workspace')
SOLUTIONS = {'filter': ('01-filter.sql', 'paid-orders'),
             'windows': ('02-windows.sql', 'revenue-windows'),
             'totals': ('03-totals.sql', 'region-totals'),
             'feedback': ('04-feedback.sql', 'feedback-decisions')}
TERMINAL = {'FINISHED', 'FAILED', 'CANCELED'}
LOCK = threading.Lock()


def http(path, method='GET', body=None, gateway=False):
    base = 'http://sql-gateway:8083/v2' if gateway else 'http://jobmanager:8081'
    data = None if body is None else json.dumps(body).encode()
    try:
        with urlopen(Request(base + path, data=data, method=method,
                             headers={'Content-Type': 'application/json'}), timeout=30) as response:
            content = response.read()
            return json.loads(content) if content else {}
    except HTTPError as error:
        raise RuntimeError(error.read().decode()[-5000:]) from error


def wait_for(fn, seconds=90):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(.3)
    raise RuntimeError('Timed out. Inspect the cluster before retrying; a job may still be running.')


def jobs(solution):
    name = 'workshop-demo-' + solution
    return [j for j in http('/jobs/overview')['jobs'] if j['name'] == name]


def read_topic(topic):
    return READERS[topic].snapshot()['records']


def snapshot(solution):
    matches = sorted(jobs(solution), key=lambda j: j['start-time'], reverse=True)
    job = matches[0] if matches else None
    detail = http('/jobs/' + job['jid']) if job else None
    checkpoints = http('/jobs/' + job['jid'] + '/checkpoints').get('latest', {}) if job else {}
    output = READERS[SOLUTIONS[solution][1]].snapshot()
    inputs = READERS['orders'].snapshot()
    return {'sampledAt': time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime()),
            'job': detail, 'checkpoints': checkpoints, 'records': output['records'],
            'recordCount': output['count'], 'latest': output['latest'],
            'input': inputs['records'], 'inputCount': inputs['count'],
            'hasStream': inputs['hasStream'], 'seeder': SEEDER.status(),
            'topic': SOLUTIONS[solution][1]}


def statement(session, sql):
    prefix = '/sessions/' + session
    operation = http(prefix + '/statements', 'POST', {'statement': sql}, True)['operationHandle']
    path = prefix + '/operations/' + operation
    def result():
        value = http(path + '/result/0?rowFormat=JSON', gateway=True)
        return value if value.get('resultType') != 'NOT_READY' else None
    value = wait_for(result)
    return value


def run(solution):
    if any(j['state'] not in TERMINAL for j in jobs(solution)):
        raise ValueError('This solution already has an active job. Refresh or stop it before rerunning.')
    if http('/overview')['slots-available'] < 1:
        raise ValueError('No free slots. Stop a previous job before running this solution.')
    session = http('/sessions', 'POST', {'sessionName': 'workshop-demo-' + solution}, True)['sessionHandle']
    try:
        # These trusted repository files contain simple SQL, with no semicolons in strings.
        setup = (ROOT / ('sql/04-feedback-tables.sql' if solution == 'feedback' else 'sql/00-tables.sql')).read_text()
        for sql in statements(setup):
            if sql.strip():
                statement(session, sql)
        statement(session, "SET 'pipeline.name' = 'workshop-demo-" + solution + "'")
        sql = (ROOT / 'sql/solutions' / SOLUTIONS[solution][0]).read_text()
        value = None
        for part in statements(sql):
            if not part.strip():
                continue
            if re.match(r"\s*SET\s+'pipeline.name'", part, re.I):
                continue  # Deck namespace keeps cancellation separate from terminal jobs.
            value = statement(session, part)
        job_id = value.get('jobID')
        if not job_id:
            fields = value.get('results', {}).get('data', [{}])[0].get('fields', [])
            job_id = fields[0] if fields else None
        if not job_id or not re.fullmatch('[0-9a-f]{32}', job_id):
            raise RuntimeError('Submission returned no Job ID. Inspect the cluster before retrying.')
        wait_for(lambda: http('/jobs/' + job_id)['state'] == 'RUNNING')
        return {'message': 'Solution running on the local Flink cluster.', 'jobId': job_id}
    finally:
        # Detached INSERT jobs continue after the planning session closes.
        http('/sessions/' + session, 'DELETE', gateway=True)


def send(fixture):
    if fixture not in ('initial', 'advance', 'late', 'recovery'):
        raise ValueError('Unknown fixture')
    if SEEDER.status()['running'] or READERS['orders'].snapshot()['hasStream']:
        raise ValueError('Continuous orders are present. Pause the stream and explicitly reset the workshop before using staged fixtures.')
    values = [json.loads(line) for line in (ROOT / 'data' / (fixture + '.jsonl')).read_text().splitlines() if line]
    existing = set(READERS['orders'].snapshot()['fixtureIds'])
    if any(v['order_id'] in existing for v in values):
        raise ValueError('This fixture is already present (possibly partially). It was not sent again. Inspect input or explicitly reset from the terminal.')
    if fixture != 'initial' and 'o-1' not in existing:
        raise ValueError('Send the initial fixture first.')
    if fixture == 'late' and len(read_topic('revenue-windows')) < 2:
        raise ValueError('Wait for both completed window results before sending the late order.')
    if fixture == 'recovery':
        state = snapshot('totals')
        if not state['job'] or state['job']['state'] != 'RUNNING' or not state['checkpoints'].get('restored'):
            raise ValueError('Restart the TaskManager, then wait for the same totals job to restore a checkpoint.')
    producer = KafkaProducer(bootstrap_servers='kafka:9092', acks='all', api_version=(2, 6, 0),
                             request_timeout_ms=10000, max_block_ms=10000)
    try:
        for value in values:
            producer.send('orders', json.dumps(value).encode()).get(timeout=15)
    finally:
        producer.close(timeout=10)
    return {'message': f'Sent {len(values)} {fixture} event(s). Refresh to observe Flink output.'}


AI = Feedback(http, wait_for, jobs)


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        try:
            parts = self.path.strip('/').split('/')
            if parts == ['feedback', 'snapshot']:
                return self.respond(200, AI.snapshot())
            if parts == ['feedback', 'inspect']:
                return self.respond(200, AI.inspect())
            if parts == ['feedback', 'model']:
                return self.respond(200, model_check())
            if parts == ['seed', 'status']:
                return self.respond(200, SEEDER.status())
            if parts == ['health']:
                return self.respond(200, {'ok': True})
            if len(parts) == 2 and parts[0] == 'solutions' and parts[1] in SOLUTIONS:
                solution = parts[1]
                if solution == 'feedback':
                    return self.respond(200, {**AI.inspect(), **AI.snapshot()})
                return self.respond(200, {'sql': (ROOT / 'sql/solutions' / SOLUTIONS[solution][0]).read_text(),
                                         'setup': (ROOT / 'sql/00-tables.sql').read_text(), **snapshot(solution)})
            self.respond(404, {'error': 'Unknown endpoint'})
        except Exception as error:
            self.respond(503, {'error': str(error)})

    def do_POST(self):
        # Same-origin JSON actions only. No cross-origin forms or generic command endpoint.
        if self.headers.get('Content-Type') != 'application/json' or self.headers.get('X-Workshop-Action') != '1':
            return self.respond(403, {'error': 'Use the workshop controls.'})
        origin = self.headers.get('Origin')
        if origin and origin != 'http://' + self.headers.get('Host', ''):
            return self.respond(403, {'error': 'Cross-origin action rejected.'})
        parts = self.path.strip('/').split('/')
        if parts in (['feedback', 'source', 'start'], ['feedback', 'source', 'pause']):
            try:
                if parts[-1] == 'pause':
                    value = COMMENTS.pause()
                else:
                    length = int(self.headers.get('Content-Length', 0))
                    if not 1 <= length <= 1024:
                        raise ValueError('Expected a small JSON source configuration.')
                    body = json.loads(self.rfile.read(length))
                    value = COMMENTS.start(**body)
                return self.respond(200, {'message': 'Comment source updated.', **value})
            except (ValueError, TypeError) as error:
                return self.respond(400, {'error': str(error)})
            except Exception as error:
                return self.respond(503, {'error': str(error)})
        if parts in (['seed', 'start'], ['seed', 'pause']):
            try:
                if parts[1] == 'pause':
                    value = SEEDER.pause()
                else:
                    length = int(self.headers.get('Content-Length', 0))
                    if length < 1 or length > 1024:
                        raise ValueError('Expected a small JSON body with rate: 1, 5 or 20.')
                    body = json.loads(self.rfile.read(length))
                    value = SEEDER.start(body.get('rate'))
                return self.respond(200, value)
            except (ValueError, AttributeError) as error:
                return self.respond(400, {'error': str(error)})
            except Exception as error:
                return self.respond(503, {'error': str(error)})
        if not LOCK.acquire(blocking=False):
            return self.respond(409, {'error': 'Another action is in progress. Refresh before retrying.'})
        try:
            parts = self.path.strip('/').split('/')
            if parts == ['feedback', 'run']:
                return self.respond(200, run_ml(AI, statement))
            if parts == ['feedback', 'run-java']:
                return self.respond(200, AI.run())
            if parts == ['feedback', 'stop']:
                return self.respond(200, AI.stop())
            if parts == ['feedback', 'warm']:
                return self.respond(200, warm())
            if len(parts) == 3 and parts[0] == 'solutions' and parts[1] in SOLUTIONS:
                solution, action = parts[1:]
                if action == 'run':
                    return self.respond(200, run(solution))
                if action == 'stop':
                    active = [j for j in jobs(solution) if j['state'] not in TERMINAL]
                    for job in active:
                        http('/jobs/' + job['jid'] + '?mode=cancel', 'PATCH')
                        wait_for(lambda: http('/jobs/' + job['jid'])['state'] in TERMINAL)
                    return self.respond(200, {'message': f'Stopped {len(active)} deck solution job(s). Kafka data remains.'})
            if len(parts) == 2 and parts[0] == 'fixtures':
                return self.respond(200, send(parts[1]))
            self.respond(404, {'error': 'Unknown action'})
        except ValueError as error:
            self.respond(409, {'error': str(error)})
        except Exception as error:
            self.respond(503, {'error': str(error)})
        finally:
            LOCK.release()


if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0', 8080), Handler).serve_forever()
