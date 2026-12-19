import html
import re
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from confluent_kafka import Producer, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

config = {"bootstrap.servers": "kafka:9092"}
fields = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
schema = pa.schema([(k, pa.int64() if i == 0 else pa.string()) for i,k in enumerate(fields)])
batch = Path(".batch.json")


def now():
    return datetime.now(timezone.utc).isoformat()


def catalog():
    return SqlCatalog("lh", uri="sqlite:////lake/catalog.sqlite", warehouse="file:///lake/warehouse")


def prepare():
    cat = catalog()
    ids = set(cat.load_table("go.silver").scan().to_arrow()["id"].to_pylist())
    cols = ("vacancy_id", "name", "description", "published_at")
    raw = cat.load_table("go.bronze").scan(selected_fields=cols).to_arrow()
    rows = []
    for r in raw.to_pylist():
        i = int(r["vacancy_id"])
        if i not in ids and not re.search(r"\bgo\b", r["name"], re.I):
            continue
        t = r["published_at"]
        day = datetime.fromtimestamp(int(t)/1000, timezone(timedelta(hours=3))).date() if t.isdigit() else datetime.fromisoformat(t).date()
        rows.append(dict(vacancy_id=i, published_on=day, name=r["name"], description=r["description"]))
    assert ids <= {r["vacancy_id"] for r in rows}
    data = pa.Table.from_pylist(rows)
    if cat.table_exists("go.silver7"):
        silver = cat.load_table("go.silver7")
    else:
        silver = cat.create_table("go.silver7", schema=data.schema)
        silver.append(data)
    ordered = silver.scan().to_arrow().sort_by([("published_on","descending"),("vacancy_id","descending")])
    unique = {}
    for r in ordered.to_pylist():
        r.pop("published_on")
        unique.setdefault(r["description"], r)
    selected = list(unique.values())[:150]
    assert len({r["vacancy_id"] for r in selected}) == 150
    print("silver",len(ids),"distinct",len({r["description"] for r in rows if r["vacancy_id"] in ids}),
          "silver7",len(rows),"unique",len(unique),"selected",len(selected),
          "from silver",sum(r["vacancy_id"] in ids for r in selected))
    batch.write_text(json.dumps(selected))
    if cat.table_exists("go.answers"):
        assert not cat.load_table("go.answers").scan().to_arrow().num_rows
    else:
        cat.create_table("go.answers", schema=schema)
    admin = AdminClient(config)
    for f in admin.create_topics([NewTopic(t,1,1) for t in ("vacancies","answers")]).values():
        f.result()


def classify(row):
    time.sleep(1)
    title = row["name"].lower().replace("ё","е")
    text = title + " " + re.sub("<[^>]+>", " ", html.unescape(row["description"])).lower().replace("ё","е")
    grades = {"lead":r"lead|teamlead|techlead|тимлид|руководител|лидер команд",
              "senior":r"senior|sr\b|сеньор|синьор|старш|ведущ",
              "middle":r"middle|мидл|миддл", "junior":r"junior|jr\b|джун|младш|стажер"}
    modes = {"гибрид":r"гибрид|hybrid|смешанн\w* формат",
             "удалённо":r"удален|дистанцион|remote|из дома",
             "офис":r"офис|on.site|office"}
    grade = next((k for s in (title,text) for k,v in grades.items() if re.search(r"\b("+v+")",s)), "unknown")
    mode = next((k for k,v in modes.items() if re.search(r"\b("+v+")",text)), "не указано")
    return dict(vacancy_id=row["vacancy_id"], grade=grade, work_format=mode, model="regex-go-v1", answered_at=now())


def send(p, topic, r):
    errors = []
    p.produce(topic,json.dumps(r).encode(),key=str(r["vacancy_id"]),on_delivery=lambda err,msg: errors.append(err))
    if p.flush(20) or errors != [None]:
        raise RuntimeError(errors)


def produce():
    p = Producer(config)
    for r in json.loads(batch.read_text()):
        send(p,"vacancies",dict(r,sent_at=now()))
        print(now(),"sent",r["vacancy_id"])


def reader(topic, group):
    c = Consumer({**config, "group.id":group,"enable.auto.commit":False,
                  "auto.offset.reset":"earliest","session.timeout.ms":10000})
    c.subscribe([topic])
    return c


def receive(c):
    while True:
        m = c.poll(1)
        if m is not None:
            if m.error():
                raise RuntimeError(m.error())
            return m,json.loads(m.value())


def decide():
    c = reader("vacancies","decision7")
    p = Producer(config)
    while True:
        m,r = receive(c)
        answer = classify(r)
        send(p,"answers",answer)
        c.commit(message=m,asynchronous=False)
        print(now(),"commit",m.offset()+1,r["vacancy_id"],flush=True)
        if m.offset()==149:
            break
    c.close()


def sink():
    tab = catalog().load_table("go.answers")
    c = reader("answers","sink7")
    pending = []
    while True:
        m,r = receive(c)
        pending.append(r)
        if len(pending)==5:
            tab.append(pa.Table.from_pylist(pending,schema=schema))
            c.commit(message=m,asynchronous=False)
            print(now(),"stored",m.offset()+1,flush=True)
            pending.clear()
        if m.offset()==149:
            break
    c.close()
