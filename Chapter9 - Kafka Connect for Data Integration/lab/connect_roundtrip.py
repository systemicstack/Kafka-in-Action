#!/usr/bin/env python3
"""Kafka Connect FileStream source and sink with a controlled converter failure."""
from pathlib import Path
import json
import time
import uuid
import urllib.request
from urllib.error import HTTPError
from confluent_kafka import Producer,Consumer
from confluent_kafka.admin import AdminClient, NewTopic
r=Path(__file__).resolve().parents[2]/"workbench/connect-data"
tag="m09-"+uuid.uuid4().hex[:10]
topic,dlq=tag+"-orders",tag+"-dlq"
source_name,sink_name=tag+"-src",tag+"-sink"
base="http://127.0.0.1:18083"
server={"bootstrap.servers":"127.0.0.1:19195"}
def api(path,verb="GET",data=None):
    q=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,method=verb,headers={"Content-Type":"application/json"})
    with urllib.request.urlopen(q,timeout=12) as f:
        v=f.read()
        return json.loads(v) if v else None
def wait(get, timeout=45):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        value=get()
        if value:return value
        time.sleep(.4)
    raise TimeoutError("expected Connect state not visible")
def create(name,config):
    api("/connectors","POST",dict(name=name,config=config))
def running(name):
    try: s=api(f"/connectors/{name}/status")
    except HTTPError as e:
        if e.code==404:return None
        raise
    failed=[x.get("trace","")[:350] for x in s["tasks"] if x["state"]=="FAILED"]
    if failed:raise RuntimeError(failed)
    return s if s["connector"]["state"]=="RUNNING" and s["tasks"] and all(t["state"]=="RUNNING" for t in s["tasks"]) else None
plugins=api("/connector-plugins")
assert any(x["class"].endswith("FileStreamSourceConnector") for x in plugins)
assert any(x["class"].endswith("FileStreamSinkConnector") for x in plugins)
adm=AdminClient(server)
for f in adm.create_topics([NewTopic(topic,1,1),NewTopic(dlq,1,1)]).values():f.result(15)
inp,out=r/f"{tag}-source.jsonl",r/f"{tag}-sink.txt"
inp.write_text('{"order_id":"A104"}\n{"order_id":"B205"}\n')
create(sink_name,{"connector.class":"org.apache.kafka.connect.file.FileStreamSinkConnector","tasks.max":"2","topics":topic,"file":f"/workbench/data/{out.name}","value.converter":"org.apache.kafka.connect.json.JsonConverter","value.converter.schemas.enable":"false","errors.tolerance":"all","errors.deadletterqueue.topic.name":dlq,"errors.deadletterqueue.context.headers.enable":"true","errors.deadletterqueue.topic.replication.factor":"1"})
create(source_name,{"connector.class":"org.apache.kafka.connect.file.FileStreamSourceConnector","tasks.max":"2","topic":topic,"file":f"/workbench/data/{inp.name}"})
try:
    for name in (source_name,sink_name):
        s=wait(lambda:running(name));print(f"RUNNING | {name} | task IDs={[v['id'] for v in s['tasks']]}",flush=True)
    wait(lambda:out.exists() and "A104" in out.read_text() and "B205" in out.read_text())
    p=Producer(server)
    p.produce(topic,b"not-json"); assert p.flush(10)==0
    with inp.open("a") as f:f.write('{"order_id":"C306"}\n')
    wait(lambda:"C306" in out.read_text())
    c=Consumer({**server,"group.id":tag+"-dlq-check","auto.offset.reset":"earliest","enable.auto.commit":False})
    c.subscribe([dlq])
    def failed_record():
        m=c.poll(.5)
        return m if m is not None and not m.error() else None
    msg=wait(failed_record); assert msg.value()==b"not-json"
    hdr=dict(msg.headers() or [])
    assert hdr["__connect.errors.topic"].decode()==topic
    c.close()
    lines=out.read_text().splitlines()
    assert len(lines)==3 and all(k in ' '.join(lines) for k in ("A104","B205","C306"))
    print(f"RECONCILIATION | source lines=3 | sink lines={len(lines)} | DLQ payload={msg.value().decode()} | source topic={topic}")
    print("PASS | one converter failure routed to DLQ while valid file rows reached sink")
finally:
    for name in (source_name,sink_name):api(f"/connectors/{name}","DELETE")
