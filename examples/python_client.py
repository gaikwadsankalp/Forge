"""Submit an idempotent echo job and wait for its recorded outcome."""
import argparse
import json
import time
import uuid
from urllib.request import Request, urlopen


def fetch(url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--key", default=str(uuid.uuid4()))
    args = parser.parse_args()
    jobs = args.url.rstrip("/") + "/v1/jobs"
    created = fetch(jobs, {"kind": "echo", "payload": {"message": "hello"}, "idempotencyKey": args.key})
    job_id = created["job"]["id"]
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        details = fetch(f"{jobs}/{job_id}")
        status = details["job"]["status"]
        if status in ("succeeded", "dead"):
            print(json.dumps(details, indent=2))
            return 0 if status == "succeeded" else 1
        time.sleep(0.25)
    raise TimeoutError(f"Job {job_id} did not finish within 60 seconds")


if __name__ == "__main__":
    raise SystemExit(main())
