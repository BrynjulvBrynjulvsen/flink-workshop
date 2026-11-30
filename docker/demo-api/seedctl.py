"""CLI for the same producer controlled by the slide deck."""
import json
import sys
from urllib.request import Request, urlopen
from urllib.error import HTTPError

command = sys.argv[1] if len(sys.argv) > 1 else 'status'
if command not in ('start', 'pause', 'status') or len(sys.argv) > (3 if command == 'start' else 2):
    sys.exit('Usage: seed.sh start [1|5|20] | pause | status')
try:
    body = json.dumps({'rate': int(sys.argv[2]) if len(sys.argv) == 3 else 5}).encode()
    request = Request('http://localhost:8080/seed/' + command,
                      method='GET' if command == 'status' else 'POST',
                      data=None if command == 'status' else body,
                      headers={'Content-Type': 'application/json', 'X-Workshop-Action': '1'})
    with urlopen(request, timeout=40) as response:
        print(json.dumps(json.load(response), indent=2))
except HTTPError as error:
    sys.exit(error.read().decode())
except ValueError:
    sys.exit('Rate must be 1, 5 or 20 events per second.')
