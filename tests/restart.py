#!/usr/bin/env python3
"""Run guardiand twice against an isolated, file-backed vx simulator."""
import json
import os
from pathlib import Path
import shutil
from http.server import BaseHTTPRequestHandler, HTTPServer
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request


def simulate(root, args):
    op = " ".join(args[:2])
    with (root / "calls").open("a") as calls:
        print(*args, file=calls)
    route = root / "target"
    stopped = (root / "stopped").exists()

    def machine(name):
        old = name == "mch_old"
        phase = "stopped" if old and stopped else "running"
        return dict(id=name, name="counter" if old else "counter-r1",
                    phase=phase, wanted=phase, on="a" if old else "b",
                    labels={"ha": "true", "ha.interval": "1", "ha.counter": "true"})

    if op == "machine list":
        return {"machines": [machine("mch_old"), machine("mch_new")] if
                (root / "created").exists() else [machine("mch_old")]}
    if op == "machine get":
        return machine(args[2])
    if op == "node list":
        return {"members": [dict(name=w, kind="worker", health="alive") for w in "ab"]}
    if op == "port get":
        return {"id": "prt_lab", "to": dict(machine=route.read_text(), net="eth0", port=8080)}
    if op == "machine tunnel":
        assert args[3] == "8080"
        line = sys.stdin.readline()
        if line.startswith("GET /state "):
            value = 37 if args[2] == "mch_old" else int((root / "restored").read_text())
            print('HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n' + json.dumps({"counter": value}), flush=True)
            return
        assert line.startswith("GET /health ")
        if args[2] == "mch_new":
            (root / "probed").touch()
        print("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nok", flush=True)
        return
    if op == "machine capture":
        points = list(root.glob("pnt_*"))
        name = f"pnt_{len(points)+1}"
        (root / name).touch()
        return {"id": name}
    if op in ("point wait", "point get"):
        assert (root / args[2]).exists()
        return dict(id=args[2], ready=True, disks=[dict(name="boot", disk="dsk_source")])
    if op == "disk copy":
        assert stopped
        return {"id": "dsk_copy"}
    if op == "disk wait":
        return {}
    if op == "machine stop":
        assert args[2] == "mch_old"
        (root / "stopped").touch()
        return {}
    if op == "machine create":
        assert stopped and args[args.index("--on") + 1] == "b"
        assert args[args.index("--point") + 1] == "pnt_1"
        (root / "created").touch(exist_ok=False)
        return {"id": "mch_new"}
    if op == "port route":
        assert args[4] == "mch_new:eth0:8080" and (root / "probed").exists()
        route.write_text("mch_new")
        # Simulate a committed route change followed by a lost RPC reply.
        sys.exit(1)
    if op == "machine remove":
        assert args[2] == "mch_old" and (root / "verified").exists()
        (root / "removed").touch()
        return {}
    raise AssertionError(args)


def wait_for(child, condition):
    for _ in range(400):
        if child.poll() is not None:
            raise RuntimeError("controller exited unexpectedly")
        if condition():
            return
        time.sleep(0.05)
    raise TimeoutError("expected transition did not occur")


def run(root, binary):
    route = root / "target"
    route.write_text("mch_old")
    (root / "restored").write_text("37")
    vx = root / "vx"
    shutil.copyfile(__file__, vx)
    vx.chmod(0o700)

    class Ingress(BaseHTTPRequestHandler):
        def do_GET(self):
            assert route.read_text() == "mch_new"
            (root / "verified").touch()
            self.send_response(200)
            self.end_headers()

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    server = HTTPServer(("127.0.0.1", 0), Ingress)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    cfg = root / "daemon.toml"
    cfg.write_text(f'''vx_bin = "{vx}"
workers = ["a", "b"]
networks = ["eth0=net_lab"]
probe_url = "http://127.0.0.1:{server.server_port}/health"
[[routes]]
port = "prt_lab"
device = "eth0"
guest_port = 8080
''')
    state = root / "state" / "state.json"
    env = dict(PATH=os.environ["PATH"], AEGIS_TRIGGER_TOKEN="local-fixture")
    cmd = [binary, "--config", cfg, "--state-dir", state.parent, "--bind", address]
    first = subprocess.Popen(cmd, env=env)
    try:
        wait_for(first, lambda: state.exists() and
                 json.loads(state.read_text())["history"]["points"])
        report = dict(machine_id="mch_old", signal=6, pid=15, exe="counter",
                      timestamp_unix=1, events=[])
        req = urllib.request.Request(f"http://{address}/crash", json.dumps(report).encode(),
                                     {"content-type": "application/json",
                                      "x-aegis-token": "local-fixture"})
        client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with client.open(req, timeout=5) as response:
            assert response.status == 202
        assert json.loads((state.parent / "incident-pnt_2.json").read_text()) == report
        wait_for(first, lambda: route.read_text() == "mch_new")
        assert "Route" in json.loads(state.read_text())["phase"]
        assert not (root / "removed").exists()
    finally:
        first.kill()
        first.wait()
    second = subprocess.Popen(cmd, env=env)
    try:
        wait_for(second, lambda: (root / "removed").exists())
        assert json.loads(state.read_text())["current_machine"] == "mch_new"
        calls = (root / "calls").read_text()
        for op in ("machine create", "disk copy", "port route", "machine remove"):
            assert calls.count(op) == 1, calls
        print("PASS — one copy, one candidate, one route change, verified before retirement")
    finally:
        second.terminate()
        second.wait()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    if Path(__file__).name == "vx":
        result = simulate(Path(__file__).parent, sys.argv[1:])
        if result is not None:
            print(json.dumps(result))
    else:
        with tempfile.TemporaryDirectory() as folder:
            run(Path(folder), sys.argv[1] if len(sys.argv) > 1 else "target/debug/guardiand")
