"""Run from hw5 with KUBECONFIG pointing to the dedicated kind cluster."""
import hashlib
import json
import math
import os
import re
import secrets
import subprocess as sp
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

NS = "hw5"
HOST = "hw5-source"
BUCKET = "hh-lake"
KEY = "vacancies.jsonl"
IMAGE = "bitnamilegacy/minio:latest"
LOG = None


def log(line):
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as stream:
        print(line, file=stream)


def stage(name):
    global LOG
    LOG = Path(f"logs/{name}.log")
    LOG.write_text("", encoding="utf-8")
    log(time.strftime("%Y-%m-%d %H:%M:%S %z"))


def run(cmd, *, quiet=False, stdin=None, denied=False, env=None):
    if not quiet:
        log("$ " + " ".join(cmd))
    proc = sp.run(cmd, input=stdin, encoding="utf-8", stdout=sp.PIPE,
                  stderr=sp.STDOUT, env=env, timeout=240)
    out = proc.stdout.strip()
    if not quiet:
        log(out)
    if denied:
        if proc.returncode == 0 or "exceeded quota" not in out:
            raise RuntimeError("Expected quota denial")
    elif proc.returncode:
        raise RuntimeError(out if stdin is None else "Secret creation failed")
    return out


def k(*args, **kwargs):
    return run(["kubectl", "--context", "kind-hw5-go", "-n", NS, *args], **kwargs)


def apply(name):
    k("apply", "-f", f"k8s/{name}.yaml")


def ready(name):
    k("wait", "--timeout=120s", "--for=condition=Ready", "pod/" + name)


def s3(port):
    client = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}",
                          region_name="us-east-1",
                          config=Config(retries={"max_attempts": 6}))
    client.list_buckets()
    return client


def upload(client, payload):
    if not any(item["Name"] == BUCKET for item in client.list_buckets()["Buckets"]):
        client.create_bucket(Bucket=BUCKET)
    client.put_object(Bucket=BUCKET, Key=KEY, Body=payload)
    stored = client.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    if stored != payload:
        raise ValueError("S3 round-trip mismatch")
    log(f"s3://{BUCKET}/{KEY} bytes={len(stored)} sha256={hashlib.sha256(stored).hexdigest()}")


def setup():
    stage("02-cluster")
    k("get", "nodes", "-o", "wide")
    k("get", "nodes", "-o", "custom-columns=NODE:.metadata.name,CPU:.status.allocatable.cpu,RAM:.status.allocatable.memory")
    k("create", "namespace", NS)
    user, password = "labuser", secrets.token_urlsafe(24)
    server = {"MINIO_ROOT_USER": user, "MINIO_ROOT_PASSWORD": password}
    client = {"AWS_ACCESS_KEY_ID": user, "AWS_SECRET_ACCESS_KEY": password}
    for name, cfg in [("s3-client", client), ("s3-server", server)]:
        secret = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name}, "stringData": cfg}
        k("create", "-f", "-", stdin=json.dumps(secret), quiet=True)
    run(["docker", "run", "-d", "--name", HOST, "--network", "kind",
         "-p", "127.0.0.1:19000:9000", "-e", "MINIO_ROOT_USER", "-e", "MINIO_ROOT_PASSWORD",
         "--entrypoint", "minio", IMAGE, "server", "/tmp/lake"], env={**os.environ, **server})
    ip = run(["docker", "inspect", "-f", "{{.NetworkSettings.Networks.kind.IPAddress}}", HOST])
    k("create", "configmap", "external-s3", f"--from-literal=endpoint=http://{ip}:9000")
    os.environ.update(client)
    upload(s3(19000), Path(KEY).read_bytes())


def job(name):
    apply(name)
    jobname = "pairs-" + name
    condition = "Failed" if name == "oom" else "Complete"
    k("wait", f"--for=condition={condition}", "--timeout=150s", f"job/{jobname}")
    pods = k("get", "pods", "-l", "job-name=" + jobname, "-o", "name").splitlines()
    for pod in pods:
        k("get", pod, "-o", "custom-columns=NAME:.metadata.name,REASON:.status.containerStatuses[0].state.terminated.reason,EXIT:.status.containerStatuses[0].state.terminated.exitCode,START:.status.startTime,END:.status.containerStatuses[0].state.terminated.finishedAt")
        output = k("logs", pod)
    if name == "oom" and "OOMKilled" not in k("describe", pods[0]):
        raise RuntimeError("Expected OOMKilled")
    return output


def memory():
    stage("03-oom")
    job("oom")
    stage("04-memory")
    profile = job("profile")
    peak = float(re.search(r"cgroup_peak_MiB=([\d.]+)", profile)[1])
    limit = math.ceil(peak * 1.25 / 8) * 8
    log(f"ceil({peak} MiB * 1.25 / 8) * 8 = {limit} MiB")
    for name in ("single", "map", "reduce"):
        path = Path(f"k8s/{name}.yaml")
        yaml = re.sub(r'(limits: .*memory: )\d+Mi', rf'\g<1>{limit}Mi', path.read_text())
        path.write_text(yaml, encoding="utf-8")
    job("single")
    export(s3(19000), "single")


def export(client, name):
    payload = client.get_object(Bucket=BUCKET, Key=name + ".json")["Body"].read()
    log(f"{name}.json sha256={hashlib.sha256(payload).hexdigest()}")
    Path(f"results/{name}.json").write_bytes(payload)


def parallel():
    stage("05-parallel")
    apply("minio")
    k("rollout", "status", "deployment/minio", "--timeout=150s")
    k("get", "pods,svc,pvc")
    forward = sp.Popen(["kubectl", "--context", "kind-hw5-go", "-n", NS, "port-forward",
                        "svc/minio", "19001:9000"], stdout=sp.DEVNULL)
    try:
        time.sleep(2)
        if forward.poll() is not None:
            raise RuntimeError("port-forward failed")
        target = s3(19001)
        payload = s3(19000).get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
        upload(target, payload)
        job("map")
        k("get", "job", "pairs-map", "-o", "custom-columns=JOB:.metadata.name,INDEXES:.status.completedIndexes")
        job("reduce")
        export(target, "parallel")
    finally:
        forward.terminate()
        forward.wait()
    stage("06-verify")
    run(["python", "verify.py"])


def schedule():
    stage("07-scheduling")
    apply("priority")
    apply("cpu-holder")
    ready("cpu-holder")
    apply("cpu-wait")
    k("wait", "--for=jsonpath={.status.conditions[0].reason}=Unschedulable",
      "pod/cpu-wait", "--timeout=60s")
    k("get", "pods")
    if "Insufficient cpu" not in k("describe", "pod/cpu-wait"):
        raise RuntimeError("Missing CPU event")
    k("delete", "pod/cpu-holder")
    ready("cpu-wait")
    k("get", "pods")
    apply("urgent")
    ready("urgent")
    k("wait", "--for=delete", "pod/cpu-wait", "--timeout=60s")
    k("get", "pods")
    events = k("get", "events", "--field-selector=involvedObject.name=cpu-wait",
               "--sort-by=.metadata.creationTimestamp")
    if "Preempt" not in events:
        raise RuntimeError("Missing preemption event")
    all_events = k("get", "events", "-o",
                   "custom-columns=OBJECT:.involvedObject.name,UID:.involvedObject.uid,REASON:.reason,MESSAGE:.message",
                   quiet=True)
    lines = [line for line in all_events.splitlines() if line.startswith(("urgent ", "cpu-wait "))]
    Path("logs/09-events.log").write_text("\n".join(lines) + "\n", encoding="utf-8")
    k("delete", "pod/urgent")


def quota():
    stage("08-quota")
    apply("quota")
    k("wait", "--for=jsonpath={.status.hard.requests\\.cpu}=500m", "resourcequota/cpu-budget", "--timeout=60s")
    apply("allowed")
    ready("allowed")
    k("describe", "quota")
    k("create", "-f", "k8s/excess.yaml", denied=True)
    k("get", "pods")
    k("delete", "pod/allowed")
    k("describe", "quota")
    jobs = k("get", "jobs", "-o",
             "custom-columns=JOB:.metadata.name,SUCCEEDED:.status.succeeded,START:.status.startTime,FINISH:.status.completionTime",
             quiet=True)
    Path("logs/10-jobs.log").write_text(jobs + "\n", encoding="utf-8")


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parent)
    stages = {"setup": setup, "memory": memory, "parallel": parallel,
              "schedule": schedule, "quota": quota}
    for step in sys.argv[1:] or stages:
        if step in ("memory", "parallel"):
            import base64
            cfg = json.loads(k("get", "secret", "s3-client", "-o", "json", quiet=True))
            os.environ.update({a: base64.b64decode(b).decode() for a, b in cfg["data"].items()})
        stages[step]()
