"""Run: python server.py, then open http://127.0.0.1:8006."""

import argparse
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from replication import Lab, Unavailable, format_log

ROOT = Path(__file__).resolve().parent
FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/static/style.css": ("static/style.css", "text/css; charset=utf-8"),
    "/static/app.js": ("static/app.js", "text/javascript; charset=utf-8"),
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_body(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, data):
        self.send_body(status, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                       "application/json; charset=utf-8")

    def do_GET(self):
        if self.path == "/api/state":
            self.send_json(200, self.server.lab.state())
        elif self.path == "/api/log":
            lines = [format_log(entry) for entry in self.server.lab.logs]
            self.send_body(200, "\n".join(lines).encode("utf-8"), "text/plain; charset=utf-8")
        elif self.path in FILES:
            name, content_type = FILES[self.path]
            self.send_body(200, (ROOT / name).read_bytes(), content_type)
        else:
            self.send_json(404, {"message": "Không tìm thấy trang."})

    def do_POST(self):
        if self.path != "/api/action":
            self.send_json(404, {"message": "Không tìm thấy API."})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise ValueError("Kích thước dữ liệu không hợp lệ.")
            data = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("Dữ liệu phải là JSON object.")
            lab = self.server.lab
            action = data.get("action")
            if action == "configure":
                lab.configure(data.get("read"), data.get("write"), data.get("policy"))
                message = "Đã áp dụng cấu hình cho các thao tác tiếp theo."
            elif action in ("write", "delete"):
                message = lab.write(data.get("client"), data.get("replica"), data.get("value"), action == "delete")
            elif action == "read":
                message = lab.read(data.get("client"), data.get("replica"))
            elif action == "sync":
                message = lab.sync(data.get("source"), data.get("target"), data.get("mode", "push-pull"))
            elif action == "gossip":
                message = lab.gossip()
            elif action == "toggle":
                message = lab.toggle(data.get("replica"))
            elif action == "demo":
                message = lab.demo(data.get("scenario"))
            elif action == "reset":
                lab.reset()
                message = "Đã đặt lại 5 replica, client và nhật ký."
            else:
                raise ValueError("Thao tác không hợp lệ.")
            self.send_json(200, {"message": message, "state": lab.state()})
        except (ValueError, UnicodeDecodeError) as error:
            self.send_json(400, {"message": str(error)})
        except Unavailable as error:
            self.send_json(503, {"message": str(error), "state": self.server.lab.state()})


def create_server(host="127.0.0.1", port=8006):
    # A sequential simulator: version IDs and write batches have one clear order.
    server = HTTPServer((host, port), Handler)
    server.lab = Lab(log_stream=sys.stdout)
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8006)
    args = parser.parse_args()
    server = create_server(args.host, args.port)
    print(f"Demo: http://{args.host}:{server.server_port}", flush=True)
    print("Step-by-step in-memory simulation of 5 replicas. Ctrl+C to stop.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
