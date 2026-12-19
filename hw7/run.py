import subprocess
import csv
from collections import Counter
from pipeline import *


def start(name):
    with open(name+".log","a") as out:
        return subprocess.Popen(["python","-c",f"from pipeline import {name}; {name}()"],stdout=out)


def measure():
    part = TopicPartition("vacancies",0)
    end = monitor.get_watermark_offsets(part,timeout=10)[1]
    pos = max(0,monitor.committed([part],timeout=10)[0].offset)
    count = catalog().load_table("go.answers").scan().to_arrow().num_rows
    print(now(),"end",end,"offset",pos,"lag",end-pos,"stored",count,"gap",end-count)
    return pos


prepare()
for name in ("sink","produce","decide"):
    Path(name+".log").write_text("")
writer = start("sink")
assert start("produce").wait()==0
monitor = Consumer({**config,"group.id":"decision7"})
measure()
begin = time.monotonic()
worker = start("decide")
while True:
    if measure()>=75:
        break
    if worker.poll() is not None:
        raise RuntimeError("decision stopped early")
    time.sleep(.55)
worker.kill()
worker.wait()
pause = time.monotonic()
print(now(),"SIGKILL",worker.returncode)
time.sleep(2)
measure()
time.sleep(118)
measure()
delay = time.monotonic()-pause
print(now(),"restart",round(delay,2))
worker = start("decide")
assert worker.wait(timeout=180)==0
assert writer.wait(timeout=60)==0
elapsed = time.monotonic()-begin
measure()
monitor.close()
rows = catalog().load_table("go.answers").scan().to_arrow().to_pylist()
expected = {r["vacancy_id"] for r in json.loads(batch.read_text())}
actual = {r["vacancy_id"] for r in rows}
print("rows",len(rows),"unique",len(actual),"missing",len(expected-actual),"extra",len(actual-expected))
assert actual==expected and len(rows)==len(actual)==150
with open("answers.csv","w") as out:
    w = csv.DictWriter(out,fields,lineterminator="\n")
    w.writeheader()
    w.writerows(sorted(rows,key=lambda r:r["answered_at"]))
for k in fields[1:3]:
    print(k,Counter(r[k] for r in rows))
print("total_s %.2f active_s %.2f total_per_min %.2f active_per_min %.2f" %
      (elapsed,elapsed-delay,9000/elapsed,9000/(elapsed-delay)))
