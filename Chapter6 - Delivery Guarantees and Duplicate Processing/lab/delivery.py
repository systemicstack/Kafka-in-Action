#!/usr/bin/env python3
"""Real Kafka/SQLite fixture. Run only against the separate local workbench."""
import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import time
import uuid
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

parser=argparse.ArgumentParser()
parser.add_argument("--bootstrap", default="127.0.0.1:19195")
parser.add_argument("--database", required=True, type=Path, help="A new unused SQLite file")
parser.add_argument("--kafka-container", default="kafka-series-workbench-kafka-1")
opts=parser.parse_args()
do=opts.database
if do.exists():parser.error("use a new database file")
do.parent.mkdir(parents=True,exist_ok=True)
tag=f"m06-{uuid.uuid4().hex[:10]}"
server={"bootstrap.servers":opts.bootstrap}
orders=tag+"-orders"
input_tx=tag+"-tx-input"
output=tag+"-derived"
admin=AdminClient(server)
for topic,f in admin.create_topics([NewTopic(i,1,1) for i in (orders,input_tx,output)]).items():
    f.result(20)
    print("TOPIC",topic,flush=True)
db=sqlite3.connect(do)
db.executescript("CREATE TABLE effect(label TEXT,event TEXT); CREATE TABLE safe(event TEXT PRIMARY KEY, order_id TEXT);")

def evt(eid):
    return {"event_id":eid,"order_id":"A104"}

def publish(p,t,e):
    p.produce(t,key=e["order_id"],value=json.dumps(e),partition=0)
    assert p.flush(15)==0

p=Producer(server)
for e in [evt("E-101"),evt("E-102")]:publish(p,orders,e)
publish(p,input_tx,evt("E-TX"))

def open_reader(label,t,iso="read_uncommitted"):
    c=Consumer({**server,"group.id":tag+"-"+label,"auto.offset.reset":"earliest",
                "enable.auto.commit":False,"isolation.level":iso})
    c.subscribe([t])
    return c

def get(c,seconds=15):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        m=c.poll(.5)
        if m is not None:
            if m.error(): raise RuntimeError(str(m.error()))
            return m
    raise TimeoutError("fixture record did not arrive")

def early():
    c=open_reader("early",orders); m=get(c); c.commit(message=m,asynchronous=False);c.close()
    c=open_reader("early",orders); next_m=get(c);c.close()
    assert (m.offset(),next_m.offset())==(0,1)
    rows=db.execute("SELECT COUNT(*) FROM effect").fetchone()[0]
    assert rows==0
    print(f"COMMIT FIRST | committed next={m.offset()+1} | restart read={next_m.offset()} | DB effects={rows}",flush=True)

def safe_write(x):
    with db:
        n=db.execute("INSERT OR IGNORE INTO safe VALUES (?,?)",(x["event_id"],x["order_id"])).rowcount
    return n

def late():
    c=open_reader("late",orders); m=get(c); c.close()
    c=open_reader("late",orders); a=get(c)
    assert a.offset()==m.offset()==0
    print(f"STOP BEFORE WRITE OR COMMIT | restart read={a.offset()}",flush=True)
    e=json.loads(a.value())
    with db:
        db.execute("INSERT INTO effect VALUES (?,?)",("plain",e["event_id"]))
    first=safe_write(e);c.close()
    c=open_reader("late",orders); b=get(c)
    assert b.offset()==0
    with db:
        db.execute("INSERT INTO effect VALUES (?,?)",("plain",e["event_id"]))
    duplicate=safe_write(json.loads(b.value()))
    c.commit(message=b,asynchronous=False)
    other=safe_write(json.loads(get(c).value()));c.close()
    repeated=db.execute("SELECT COUNT(*) FROM effect").fetchone()[0]
    counts=db.execute("SELECT order_id,COUNT(*) FROM safe GROUP BY order_id").fetchall()
    assert (first,duplicate,other,repeated,counts)==(1,0,1,2,[("A104",2)])
    print(f"WRITE FIRST | replay read={b.offset()} | plain effects={repeated}",flush=True)
    print(f"EVENT ID STRATEGY | first={first} repeat={duplicate} distinct_update={other} | A104 effects={counts[0][1]}",flush=True)

def transaction():
    key="tx-reader"
    tx=Producer({**server,"transactional.id":tag+"-producer"})
    tx.init_transactions(20)
    r=open_reader(key,input_tx); a=get(r)
    tx.begin_transaction()
    publish(tx,output,evt("E-ABORT"))
    tx.send_offsets_to_transaction([TopicPartition(input_tx,0,a.offset()+1)],r.consumer_group_metadata(),20)
    tx.abort_transaction(20)
    r.close()
    r=open_reader(key,input_tx); b=get(r)
    assert a.offset()==b.offset()==0
    tx.begin_transaction()
    publish(tx,output,evt("E-COMMIT"))
    tx.send_offsets_to_transaction([TopicPartition(input_tx,0,b.offset()+1)],r.consumer_group_metadata(),20)
    tx.commit_transaction(20)
    checkpoint=r.committed([TopicPartition(input_tx,0)],timeout=10)[0].offset
    r.close()
    def native_read(mode,count):
        raw=subprocess.check_output(["docker","exec",opts.kafka_container,
            "/opt/kafka/bin/kafka-console-consumer.sh","--bootstrap-server","kafka:29092",
            "--topic",output,"--from-beginning","--isolation-level",mode,
            "--max-messages",str(count),"--timeout-ms","8000"], text=True, stderr=subprocess.PIPE, timeout=18)
        return [json.loads(line)["event_id"] for line in raw.splitlines() if line.startswith("{")]
    seen=native_read("read_uncommitted",2)
    approved=native_read("read_committed",1)[0]
    assert checkpoint==1 and seen==["E-ABORT","E-COMMIT"] and approved=="E-COMMIT", (checkpoint, seen, approved)
    print(f"KAFKA TRANSACTION | abort leaves input at {b.offset()} | committed next={checkpoint}",flush=True)
    print(f"OUTPUT VISIBILITY | read_uncommitted={seen} | first read_committed={approved}",flush=True)

try:
    early();late();transaction()
    print("PASS | verified Kafka records and SQLite effects",flush=True)
finally:
    db.close()
