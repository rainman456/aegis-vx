"""Log acknowledged counter values and ambiguous requests as JSON Lines."""
import argparse
import json
import time
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("url", help="base URL of the dedicated test counter")
parser.add_argument("--count", type=int, default=100)
parser.add_argument("--interval", type=float, default=1.0)
args = parser.parse_args()
if args.count < 1 or args.interval < 0:
    parser.error("choose a positive count and nonnegative interval")
client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
for seq in range(args.count):
    req = urllib.request.Request(args.url.rstrip("/") + "/increment", method="POST")
    row = {"request": seq, "sent_ns": time.time_ns()}
    try:
        with client.open(req, timeout=2) as response:
            value = json.loads(response.read(1024))["counter"]
            if type(value) is not int or value < 0:
                raise ValueError("invalid counter")
            row["ack"] = value
    except (OSError, ValueError, KeyError, TypeError) as exc:
        row["uncertain"] = str(exc)
    row["ended_ns"] = time.time_ns()
    print(json.dumps(row), flush=True)
    if seq + 1 < args.count:
        time.sleep(args.interval)
