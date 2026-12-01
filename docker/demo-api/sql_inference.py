"""Render fixed, inspectable SQL; never accept SQL or endpoints from the browser."""
import hashlib
import json
import re
from pathlib import Path

ROOT = Path('/workspace')


def statements(text):
    # Repository SQL includes prompts containing apostrophes, semicolons and --.
    # Tokenize quoted literals/identifiers and comments before splitting statements.
    tokens = re.findall(r"'(?:''|[^'])*'|`(?:``|[^`])*`|--[^\n]*|;|[^'`;\-]+|-", text)
    current = []
    for token in tokens:
        if token.startswith('--'):
            continue
        if token == ';':
            if ''.join(current).strip():
                yield ''.join(current).strip()
            current = []
        else:
            current.append(token)
    if ''.join(current).strip():
        yield ''.join(current).strip()


def files(endpoint, model, digest='INSTALLED_MODEL_DIGEST'):
    modelfile = (ROOT / 'models/customer-feedback/Modelfile').read_text()
    system = modelfile.split('SYSTEM """', 1)[1].split('"""', 1)[0].strip()
    # The provider sends its own system message, overriding the Modelfile SYSTEM.
    # Include the policy and examples explicitly, from the same source of truth.
    examples = '\n'.join(line.removeprefix('MESSAGE ') for line in modelfile.splitlines()
                         if line.startswith('MESSAGE '))
    system += '\n\nExamples of the required JSON response:\n' + examples
    model_template = (ROOT / 'sql/05-model.sql').read_text()
    predict_template = (ROOT / 'sql/solutions/05-predict.sql').read_text()
    identity = json.dumps({'system': system, 'modelSql': model_template,
                           'inferenceSql': predict_template, 'model': model}, sort_keys=True)
    prompt_hash = hashlib.sha256(identity.encode()).hexdigest()
    values = {'endpoint': endpoint.rstrip('/') + '/v1/chat/completions',
              'model': model, 'digest': digest, 'prompt_hash': prompt_hash,
              'system_prompt': system}
    def render(text):
        return re.sub(r'\{\{(\w+)\}\}', lambda m: "'" + values[m[1]].replace("'", "''") + "'", text)
    return {'modelSql': render(model_template), 'predictionSql': render(predict_template),
            'predictionSetup': (ROOT / 'sql/05-prediction-tables.sql').read_text(),
            'validationSetup': (ROOT / 'sql/06-validation-tables.sql').read_text(),
            'validationSql': (ROOT / 'sql/solutions/06-validate.sql').read_text(),
            'sqlPromptHash': prompt_hash}


def run(feedback, statement):
    from feedback import model_check, ENDPOINT, MODEL
    if feedback.active_inference():
        raise ValueError('Inference or validation is already active. Stop inference before changing modes.')
    if feedback.http('/overview')['slots-available'] < 2:
        raise ValueError('SQL inference and validation need two free slots; routing needs a third. Stop earlier solutions first.')
    identity = model_check()
    sql = files(ENDPOINT, MODEL, identity['digest'])
    started = []
    try:
        for name, setup, inserts in [
            ('ai-validate', sql['validationSetup'], [sql['validationSql']]),
            ('ai-ml', sql['predictionSetup'], [sql['modelSql'], sql['predictionSql']]),
        ]:
            session = feedback.http('/sessions', 'POST', {'sessionName': 'workshop-demo-' + name}, True)['sessionHandle']
            try:
                for part in statements(setup):
                    statement(session, part)
                statement(session, "SET 'pipeline.name' = 'workshop-demo-" + name + "'")
                for text in inserts:
                    for part in statements(text):
                        result = statement(session, part)
                job_id = result.get('jobID')
                if not job_id:
                    job_id = result.get('results', {}).get('data', [{}])[0].get('fields', [None])[0]
                if not job_id or not re.fullmatch('[a-f0-9]{32}', job_id):
                    raise RuntimeError('No job ID returned; inspect the cluster before retrying.')
                started.append(job_id)
                def running():
                    state = feedback.http('/jobs/' + job_id)['state']
                    if state in ('FAILED', 'CANCELED', 'FINISHED'):
                        raise RuntimeError(f'{name} is {state}; inspect Flink exceptions.')
                    return state == 'RUNNING'
                feedback.wait_for(running)
            finally:
                feedback.http('/sessions/' + session, 'DELETE', gateway=True)
    except Exception:
        # Cancel only jobs from this partial submission; never earlier workshop jobs.
        for job_id in started:
            feedback.http('/jobs/' + job_id + '?mode=cancel', 'PATCH')
        raise
    return {'message': 'ML_PREDICT and SQL validation running on local TaskManagers. Run routing SQL next.',
            'jobId': started[-1], 'validationJobId': started[0], 'promptHash': sql['sqlPromptHash']}
