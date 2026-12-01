"""Test-only Ollama HTTP double; never used by the workshop or real-model checks."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        comment=json.loads(body['messages'][-1]['content'])['comment']
        if comment=='TEST transport failure':
            self.send_response(503); self.end_headers(); self.wfile.write(b'Unavailable'); return
        result={'reason':'Fixture response','relevant':True,'inappropriate':False,'category':'other','sanitized_text':comment}
        if comment=='TEST invalid response':
            result={'unexpected':'field'}
        if self.path == '/v1/chat/completions':
            reply={'id':'test-completion','object':'chat.completion','created':1,'model':'test-http-double',
                   'choices':[{'index':0,'finish_reason':'stop','message':{'role':'assistant','content':json.dumps(result)}}]}
        else:
            reply={'done':True,'done_reason':'stop','message':{'content':json.dumps(result)}}
        data=json.dumps(reply).encode()
        self.send_response(200); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)

HTTPServer(('0.0.0.0',11434),Handler).serve_forever()
