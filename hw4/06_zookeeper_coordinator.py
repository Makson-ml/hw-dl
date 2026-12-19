import kazoo.client
import kazoo.exceptions
import json
import time
import os
import sys
import signal
import boto3
import collections
import itertools
import re
from datetime import datetime
from pathlib import Path

ZK_HOSTS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
SESSION_TIMEOUT = 10
RUN = os.getenv("ZK_RUN", "default")
ROOT = f"/coordinator/{RUN}"
LEADER_PATH = ROOT + "/leader_lock"
CHECKPOINT_PATH = ROOT + "/checkpoint"
RESULT_PATH = ROOT + "/result"
EPOCH_PATH = ROOT + "/epoch"

S3_ENDPOINT = "http://127.0.0.1:9000"
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "test")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
BUCKET = "hh-lake"
KEY = "vacancies.jsonl"
CHUNK_SIZE = 2 * 1024 * 1024

COORDINATOR_ID = f"coord_{os.getpid()}"


class Coordinator:
    def __init__(self, enable_fencing=False):
        self.zk = None
        self.is_leader = False
        self.my_epoch = 0
        self.checkpoint = {"processed_bytes": 0, "results": {}}
        self.enable_fencing = enable_fencing
        self.log_dir = Path(__file__).parent / "logs"
        self.log_dir.mkdir(exist_ok=True)
        self.log_file = self.log_dir / f"{COORDINATOR_ID}_{time.time_ns()}.log"
        self.file_size = 0

    def log(self, msg):
        timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        log_msg = f"[{timestamp}] [{COORDINATOR_ID}] {msg}"
        with self.log_file.open("a", encoding="utf-8") as log:
            print(log_msg, file=log)
        print(log_msg, flush=True)

    def connect_zk(self):
        self.log(f"Connecting to ZooKeeper (session timeout: {SESSION_TIMEOUT}s)...")
        self.zk = kazoo.client.KazooClient(hosts=ZK_HOSTS, timeout=SESSION_TIMEOUT)
        self.zk.start()
        self.log("Connected to ZooKeeper")

        for path in [ROOT, CHECKPOINT_PATH, RESULT_PATH, EPOCH_PATH]:
            self.zk.ensure_path(path)

    def participate_in_election(self):
        self.log("Participating in leader election...")
        while True:
            try:
                _, epoch = self.zk.get(EPOCH_PATH)
                self.my_epoch = epoch.version + 1
                tx = self.zk.transaction()
                tx.create(LEADER_PATH, COORDINATOR_ID.encode(), ephemeral=True)
                tx.set_data(EPOCH_PATH, str(self.my_epoch).encode(), version=epoch.version)
                self.commit(tx)
                self.is_leader = True
                self.log(f"BECAME LEADER. My epoch: {self.my_epoch}")
                break
            except (kazoo.exceptions.NodeExistsError, kazoo.exceptions.BadVersionError):
                self.is_leader = False
                self.log("Not leader, waiting...")
                while self.zk.exists(LEADER_PATH):
                    time.sleep(1)
                self.log("Leader node disappeared. Retrying election...")

        self.run_computation()

    def commit(self, tx):
        results = tx.commit()
        for result in results:
            if isinstance(result, Exception) and not isinstance(result, kazoo.exceptions.RolledBackError):
                raise result
        if any(isinstance(result, Exception) for result in results):
            raise RuntimeError("Transaction rolled back")
        return results[-1]

    def load_checkpoint(self):
        try:
            data, _ = self.zk.get(CHECKPOINT_PATH)
            if data:
                self.checkpoint = json.loads(data.decode())
                self.log(f"Loaded checkpoint: processed {self.checkpoint['processed_bytes']} bytes")
        except kazoo.exceptions.NoNodeError:
            self.log("Checkpoint not found, starting from scratch")

    def save_checkpoint(self):
        data = json.dumps(self.checkpoint).encode()
        tx = self.zk.transaction()
        tx.check(EPOCH_PATH, self.my_epoch)
        tx.set_data(CHECKPOINT_PATH, data)
        try:
            self.commit(tx)
        except kazoo.exceptions.BadVersionError:
            self.log("Stale checkpoint skipped")
            return
        self.log(f"Checkpoint saved: {self.checkpoint['processed_bytes']} bytes")

    def get_file_size(self):
        s3 = boto3.client('s3', endpoint_url=S3_ENDPOINT, aws_access_key_id=ACCESS_KEY,
                          aws_secret_access_key=SECRET_KEY)
        return s3.head_object(Bucket=BUCKET, Key=KEY)['ContentLength']

    def read_chunk(self, start, length):
        s3 = boto3.client('s3', endpoint_url=S3_ENDPOINT, aws_access_key_id=ACCESS_KEY,
                          aws_secret_access_key=SECRET_KEY)
        range_header = f"bytes={start}-{start + length - 1}"
        response = s3.get_object(Bucket=BUCKET, Key=KEY, Range=range_header)
        raw_bytes = response['Body'].read()

        if start + length < self.file_size:
            last_newline = raw_bytes.rfind(b'\n')
            if last_newline != -1:
                raw_bytes = raw_bytes[:last_newline]
                length = last_newline + 1
        return raw_bytes.decode('utf-8'), length

    def mapper(self, chunk_data):
        local_counts = collections.defaultdict(int)
        for line in chunk_data.split('\n'):
            line = line.strip()
            if not line:
                continue
            try:
                line = re.sub(r',\s*}', '}', line)
                line = re.sub(r',\s*]', ']', line)
                vac = json.loads(line)

                name_lower = vac.get('name', '').lower()
                skills_raw = vac.get('key_skills', [])

                if isinstance(skills_raw, list):
                    skills_list = [str(s) for s in skills_raw if s]
                elif isinstance(skills_raw, str):
                    skills_list = [skills_raw]
                else:
                    skills_list = []

                has_go = 'golang' in name_lower or 'goland' in name_lower
                if not has_go:
                    for s in skills_list:
                        if s.lower().strip() in ['go', 'golang', 'goland']:
                            has_go = True
                            break
                if not has_go:
                    continue

                skills = sorted(list(set([s.lower().strip() for s in skills_list if str(s).strip() != ''])))
                if not skills:
                    continue

                for s in skills:
                    local_counts[('S', s)] += 1
                for pair in itertools.combinations(skills, 2):
                    local_counts[('P', pair)] += 1
                for triple in itertools.combinations(skills, 3):
                    local_counts[('T', triple)] += 1
            except json.JSONDecodeError:
                continue
        return local_counts

    def run_computation(self):
        self.log("Starting computation...")
        self.load_checkpoint()
        self.file_size = self.get_file_size()
        start = self.checkpoint["processed_bytes"]
        self.log(f"Starting from position: {start} / {self.file_size} bytes")

        while start < self.file_size:
            length = min(CHUNK_SIZE, self.file_size - start)
            chunk_text, actual_length = self.read_chunk(start, length)
            chunk_results = self.mapper(chunk_text)

            for k, v in chunk_results.items():
                key_str = f"{k[0]}|{','.join(k[1]) if isinstance(k[1], tuple) else k[1]}"
                self.checkpoint["results"][key_str] = self.checkpoint["results"].get(key_str, 0) + v

            start += actual_length
            self.checkpoint["processed_bytes"] = start

            if start % (5 * 1024 * 1024) < actual_length:
                self.save_checkpoint()

            time.sleep(0.2)

        self.save_checkpoint()
        self.log("Computation finished!")
        self.write_result()

    def write_result(self):
        counts = self.checkpoint["results"]
        reference = Path(__file__).resolve().parents[1] / "hw3" / "mr_results.json"
        if counts != json.loads(reference.read_text(encoding="utf-8")):
            raise ValueError("Result differs from HW3")
        self.log(f"HW3 match: {len(counts)} keys")
        key = f"results/{RUN}/epoch-{self.my_epoch}-{COORDINATOR_ID}.json"
        s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=ACCESS_KEY,
                          aws_secret_access_key=SECRET_KEY)
        s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(counts, ensure_ascii=False).encode())
        pointer = json.dumps({"epoch": self.my_epoch, "key": key}).encode()
        if self.enable_fencing:
            tx = self.zk.transaction()
            tx.check(EPOCH_PATH, self.my_epoch)
            tx.set_data(RESULT_PATH, pointer, version=0)
            try:
                stat = self.commit(tx)
            except kazoo.exceptions.BadVersionError:
                self.log(f"BadVersionError: rejected epoch {self.my_epoch}")
                return False
        else:
            stat = self.zk.set(RESULT_PATH, pointer)
        self.log(f"Записал результат {key}, version={stat.version}")
        return True

    def stop(self):
        if self.zk:
            self.zk.stop()
            self.zk.close()
        self.log("Coordinator stopped")


if __name__ == "__main__":
    enable_fencing = os.getenv("FENCING") == "1" or "--fencing" in sys.argv
    coord = Coordinator(enable_fencing=enable_fencing)


    def signal_handler(sig, frame):
        coord.log("Stop signal received")
        sys.exit(0)


    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        coord.connect_zk()
        coord.participate_in_election()
    except Exception as e:
        coord.log(f"Error: {e}")
        raise
    finally:
        coord.stop()
