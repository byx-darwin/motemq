"""Loopback demonstration only. Prints test payloads, never headers or tokens."""
import argparse
from http.server import BaseHTTPRequestHandler, HTTPServer
import json


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != '/mqtt':
            return self.reply(404)
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 512 * 1024:
                return self.reply(413)
            event = json.loads(self.rfile.read(length))
            if not isinstance(event, dict) or not self.headers.get('Idempotency-Key') or (
                self.headers['Idempotency-Key'] != event.get('id')
            ):
                return self.reply(400)
        except (ValueError, RecursionError):
            return self.reply(400)
        status = 503 if self.server.fail_first else 204
        self.server.fail_first = False
        print(json.dumps({'status': status, 'event': event}), flush=True)
        self.reply(status)

    def reply(self, status):
        self.send_response(status)
        self.end_headers()


if __name__ == '__main__':
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument('--port', type=int, default=18090)
    args.add_argument('--fail-first', action='store_true', help='Return 503 once to demonstrate retries')
    options = args.parse_args()
    with HTTPServer(('127.0.0.1', options.port), Receiver) as server:
        server.fail_first = options.fail_first
        print(f'http://127.0.0.1:{server.server_port}/mqtt', flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
