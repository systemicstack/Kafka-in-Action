#!/usr/bin/env python3
"""Real retained replay and offset boundary, plus a compacted-topic projection."""
import time
import uuid
import json
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
server={"bootstrap.servers":"127.0.0.1:19195"}
tag="m07-"+uuid.uuid4().hex[:10]
history,state=tag+"-history",tag+"-state"
a=AdminClient(server)
topics=[NewTopic(history,1,1,config={"cleanup.policy":"delete"}), NewTopic(state,1,1,config={"cleanup.policy":"compact"})]
for name,f in a.create_topics(topics).items(): f.result(20);print("TOPIC",name,flush=True)
p=Producer(server)
def send(topic,key,value):
    p.produce(topic,key=key,value=json.dumps(value) if value is not None else None,partition=0)
def all_rows(topic,reader):
    c=Consumer({**server,"group.id":tag+"-"+reader,"enable.auto.commit":False,"auto.offset.reset":"earliest","enable.partition.eof":True})
    part=TopicPartition(topic,0)
    lo,hi=c.get_watermark_offsets(part,timeout=10)
    c.assign([TopicPartition(topic,0,lo)])
    records=[]
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline and lo!=hi:
            m=c.poll(.25)
            if m is None:continue
            if m.error():raise RuntimeError(str(m.error()))
            records.append((m.offset(),m.key().decode(),json.loads(m.value()) if m.value() is not None else None))
            if m.offset()>=hi-1: break
        if lo<hi and (not records or records[-1][0]!=hi-1): raise TimeoutError((lo,hi,records))
    finally:c.close()
    return lo,hi,records

def view(records):
    out={}
    for _,key,value in records:
        if value is None:out.pop(key,None)
        else:out[key]=value
    return out

for order,status in [("A104","placed"),("B205","placed"),("A104","packed"),("B205","cancelled"),("A104","shipped")]:
    send(history,order,status)
    send(state,order,None if status=="cancelled" else status)
assert p.flush(10)==0
lo,hi,old=all_rows(history,"rebuild")
lo2,hi2,compact=all_rows(state,"projection")
assert (lo,hi)==(0,5) and view(compact)=={"A104":"shipped"}
assert any(key=="B205" and value is None for _,key,value in compact)
print(f"HISTORY | [{lo},{hi}) | {old}")
print(f"STATE TOPIC | [{lo2},{hi2}) | raw={compact} | projection={view(compact)}")
# A controlled explicit deletion exposes the same earliest-offset question.
# It is not a timed retention test and does not claim background cleanup happened.
a.delete_records([TopicPartition(history,0,3)])[TopicPartition(history,0,3)].result(20)
lo,hi,after=all_rows(history,"bounded-rebuild")
assert (lo,hi)==(3,5) and [x[0] for x in after]==[3,4]
print(f"AFTER EXPLICIT DELETE | [{lo},{hi}) | retained offsets={[x[0] for x in after]}")
print("PASS | replay boundary and tombstone application verified; physical background compaction not measured")
