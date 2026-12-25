"""Observe native background compaction without deleting offsets through the Admin API."""
import time
import uuid
from confluent_kafka import Consumer, Producer, TopicPartition, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
server={"bootstrap.servers":"127.0.0.1:19195"}
name="m07-compact-"+uuid.uuid4().hex[:7]
a=AdminClient(server)
cfg={"cleanup.policy":"compact","segment.bytes":"1048576","segment.ms":"1000",
     "min.cleanable.dirty.ratio":"0.01","min.compaction.lag.ms":"15000"}
a.create_topics([NewTopic(name,1,1,config=cfg)])[name].result(15)
print("COMPACTION POLICY | compact | segment roll interval=1s | short local demonstration settings",flush=True)
p=Producer(server)
def send(key,label):
    p.produce(name,key=key,value=(label+"|"+("x"*720)),partition=0)
    assert p.flush(8)==0
def snapshot():
    c=Consumer({**server,"group.id":name+"-inspection","enable.auto.commit":False,"enable.partition.eof":True})
    lo,hi=c.get_watermark_offsets(TopicPartition(name,0),timeout=7)
    c.assign([TopicPartition(name,0,lo)])
    rows=[]
    try:
        deadline=time.monotonic()+8
        while time.monotonic()<deadline:
            m=c.poll(.4)
            if not m:continue
            if m.error():
                if m.error().code()==KafkaError._PARTITION_EOF: return lo,hi,rows
                raise RuntimeError(m.error())
            rows.append((m.offset(),m.key().decode(),m.value().decode().split("|",1)[0]))
        raise TimeoutError("snapshot did not reach EOF")
    finally:c.close()
for i in range(1,9):send("A104",f"v{i}")
time.sleep(1.35)
send("B205","placed")
send("C306","placed")
before=snapshot()
a_rows=[x for x in before[2] if x[1]=="A104"]
assert len(a_rows)==8,before
print(f"BEFORE CLEANING | A104 offsets={[r[0] for r in a_rows]} | latest={a_rows[-1][0]}:{a_rows[-1][2]}",flush=True)
begin=time.monotonic()
print("WAIT FOR BROKER CLEANER | no administrative delete is issued",flush=True)
while time.monotonic()-begin<75:
    time.sleep(2)
    after=snapshot()
    a_rows2=[x for x in after[2] if x[1]=="A104"]
    if a_rows2==[a_rows[-1]]:
        assert {x[1] for x in after[2]}=={"A104","B205","C306"}
        assert after[1]==before[1]
        print(f"AFTER CLEANING | physical A104 offsets={[r[0] for r in a_rows2]} | latest={a_rows2[0][0]}:{a_rows2[0][2]}",flush=True)
        print(f"OFFSET CHECK | log end still {after[1]} | surviving offsets={[r[0] for r in after[2]]}",flush=True)
        print(f"PASS | native background compaction observed after {time.monotonic()-begin:.1f}s; surviving offsets unchanged",flush=True)
        break
else:raise TimeoutError(f"background cleanup did not complete in this run: {after}")
