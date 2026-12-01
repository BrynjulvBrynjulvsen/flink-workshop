"""Terminal equivalent of the deck's allowlisted feedback controls."""
import json
import sys
from urllib.request import Request, urlopen
from urllib.error import HTTPError

args = sys.argv[1:] or ['status']
action = args[0]
paths = {'run':'feedback/run', 'run-java':'feedback/run-java', 'stop':'feedback/stop', 'pause':'feedback/source/pause',
         'start':'feedback/source/start', 'run-sql':'solutions/feedback/run',
         'stop-sql':'solutions/feedback/stop', 'status':'feedback/snapshot',
         'check':'feedback/model', 'warm':'feedback/warm', 'inspect':'feedback/inspect'}
if action not in paths:
    raise SystemExit('Usage: feedback.sh run|run-java|stop|run-sql|stop-sql|pause|status|check|warm|inspect|start [rate] [once|loop] [seed] [12|60]')
body = {}
if action == 'start':
    body = {'rate':float(args[1]) if len(args)>1 else .2, 'mode':args[2] if len(args)>2 else 'once',
            'seed':int(args[3]) if len(args)>3 else 42, 'size':int(args[4]) if len(args)>4 else 12}
method = 'GET' if action in ('status','check','inspect') else 'POST'
request = Request('http://localhost:8080/'+paths[action], method=method,
    data=json.dumps(body).encode() if method=='POST' else None,
    headers={'Content-Type':'application/json','X-Workshop-Action':'1'})
try:
    with urlopen(request,timeout=180) as response:
        print(json.dumps(json.load(response),indent=2))
except HTTPError as error:
    raise SystemExit(error.read().decode())
