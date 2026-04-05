#!/usr/bin/env python3
import argparse
import json
import subprocess
import time
import urllib.request


def run(cmd):
    print("+", " ".join(cmd))
    subprocess.run(cmd, check=True)


def put(node, key, value):
    req = urllib.request.Request(
        f"{node}/kv/{key}",
        data=json.dumps({"value": value}).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urllib.request.urlopen(req, timeout=3) as resp:
        return json.loads(resp.read())


def get(node, key):
    with urllib.request.urlopen(f"{node}/kv/{key}", timeout=3) as resp:
        return json.loads(resp.read())


def main():
    parser = argparse.ArgumentParser(description="Mini-Dynamo Docker chaos demo")
    parser.add_argument("--project", default="dynamo-distributed-key-value")
    parser.add_argument("--node", default="minidynamo-node4")
    parser.add_argument("--coordinator", default="http://localhost:8081")
    args = parser.parse_args()

    key = "chaos-key"
    print("baseline write")
    print(put(args.coordinator, key, "before-failure"))

    print(f"killing {args.node}")
    run(["docker", "kill", args.node])
    time.sleep(1)

    print("write while one node is down")
    print(put(args.coordinator, key, "during-failure"))

    print(f"restarting {args.node}")
    run(["docker", "start", args.node])
    print("waiting for hinted handoff/read repair")
    time.sleep(5)

    print("final read")
    print(json.dumps(get(args.coordinator, key), indent=2))


if __name__ == "__main__":
    main()
