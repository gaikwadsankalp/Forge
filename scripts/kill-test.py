"""Verify expiry and redelivery after SIGKILL of one of two worker JVMs."""
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.error import URLError
from urllib.request import Request, urlopen
import uuid


ROOT = Path(__file__).resolve().parents[1]


def request(url, body=None):
    payload = json.dumps(body).encode() if body is not None else None
    req = Request(url, data=payload, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=10) as response:
        return json.load(response)


def main():
    project = "forge-kill-" + uuid.uuid4().hex[:12]
    environment = dict(os.environ, SERVER_PORT="0", POSTGRES_PORT="0")

    def compose(*args):
        return subprocess.check_output(["docker", "compose", "-p", project, *args],
                                       cwd=ROOT, env=environment, text=True).strip()

    try:
        compose("up", "-d", "--build")
        port = compose("port", "api", "8080").rsplit(":", 1)[1]
        api = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                if request(api + "/actuator/health")["status"] == "UP":
                    break
            except (URLError, ConnectionError):
                pass
            time.sleep(0.25)
        else:
            raise TimeoutError("API startup")

        jobs = api + "/v1/jobs"
        ids = {request(jobs, {"kind": "sleep", "payload": {"ms": 750}})["job"]["id"]
               for _ in range(200)}
        workers = compose("ps", "-q", "worker").splitlines()
        if len(workers) != 2 or len(ids) != 200:
            raise RuntimeError("Expected two worker JVMs and 200 distinct submissions")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            running = request(jobs + "?status=running&limit=200")["jobs"]
            owners = {job["lockedBy"].rsplit("-worker-", 1)[0] for job in running}
            if len(owners) == 2:
                break
            time.sleep(0.1)
        else:
            raise TimeoutError("Both worker processes must own live jobs before the kill")

        killed = time.monotonic()
        subprocess.run(
            ["docker", "kill", "--signal", "KILL", workers[0]], check=True, capture_output=True)
        recovered = None
        deadline = killed + 180
        while time.monotonic() < deadline:
            rows = request(jobs + "?limit=200")["jobs"]
            retried = [job for job in rows if job["totalAttempts"] > 1 and job["status"] == "succeeded"]
            if retried and recovered is None:
                recovered = time.monotonic() - killed
            if {job["id"] for job in rows if job["status"] == "succeeded"} == ids:
                break
            time.sleep(0.25)
        else:
            raise TimeoutError("All submitted jobs must succeed on the surviving JVM")
        drained = time.monotonic() - killed
        if recovered is None:
            raise AssertionError("Expected at least one redelivery")
        for job in retried:
            history = request(jobs + "/" + job["id"])["attempts"]
            if [item["outcome"] for item in history] != ["lease_expired", "succeeded"]:
                raise AssertionError(history)
            if history[0]["workerId"].rsplit("-worker-", 1)[0] == history[1]["workerId"].rsplit("-worker-", 1)[0]:
                raise AssertionError("Redelivery must run on a different JVM")
        print(f"succeeded={len(ids)} redelivered={len(retried)} "
              f"first_recovered_seconds={recovered:.3f} drain_seconds={drained:.3f}")
    finally:
        compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
