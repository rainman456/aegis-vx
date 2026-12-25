"""Exercise real guest binaries on loopback. Requires free UDP 9101 and TCP 9100/8080."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, ProxyHandler

bin_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "target/debug")
client = build_opener(ProxyHandler({}))


def request(port, path, method="GET"):
    req = Request(f"http://127.0.0.1:{port}/{path}", method=method)
    with client.open(req, timeout=2) as result:
        return result.read()


@contextmanager
def server(name, port, **settings):
    env = {key: value for key, value in os.environ.items() if not key.startswith("AEGIS_")}
    child = subprocess.Popen([bin_dir / name], env={**env, **settings})
    try:
        for _ in range(100):
            if child.poll() is not None:
                raise RuntimeError(f"{name} exited with {child.returncode}")
            try:
                if request(port, "health") == b"ok":
                    break
            except URLError:
                time.sleep(0.05)
        else:
            raise TimeoutError(name)
        yield
    finally:
        child.terminate()
        child.wait(timeout=5)


with server("aegis-agent", 9100), server("demo-app", 8080, AEGIS_DEMO_RECORD="true"):
    for n in range(1, 33):
        assert json.loads(request(8080, "increment", "POST"))["counter"] == n
    for _ in range(100):
        stats = json.loads(request(9100, "stats"))
        if stats["retained"] + stats["sampled_out"] == 33:
            break
        time.sleep(0.01)
    events = json.loads(request(9100, "events"))
    assert events[0]["kind"] == "app.start"
    writes = {event["detail"].split()[0] for event in events[1:]}
    assert {"counter=16", "counter=32"} <= writes
    assert stats["retained"] + stats["sampled_out"] == 33
    assert stats["policy"] == os.environ.get("EXPECT_POLICY", "rust")
    try:
        request(8080, "simulate-crash", "POST")
    except HTTPError as exc:
        assert exc.code == 404
    else:
        raise AssertionError("crash route enabled without opt-in")
    print(stats)
