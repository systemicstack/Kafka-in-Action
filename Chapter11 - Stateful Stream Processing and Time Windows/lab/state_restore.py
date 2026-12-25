"""Prove fresh-local-state recovery before reading a fresh input event."""
from pathlib import Path
import sys,time,uuid
from confluent_kafka import Consumer, TopicPartition
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'workbench/streams'))
from live_tools import make_topics,worker,send,read,watermarks,client,server

tag='m11-restore-'+uuid.uuid4().hex[:6]+'-'
inp,out,final=[tag+s for s in ('orders-by-region','window-updates','window-final')]
def count(b):return int.from_bytes(b,'big',signed=True)
def committed():
    c=Consumer({**server,"group.id":tag+"streams","enable.auto.commit":False})
    try: return c.committed([TopicPartition(inp,0)],timeout=6)[0].offset
    finally:c.close()
def wait_for(offset):
    until=time.monotonic()+25
    while time.monotonic()<until:
        if committed()==offset:return
        time.sleep(.3)
    raise TimeoutError(f'Expected saved next position {offset}, got {committed()}')
make_topics(inp,out,final)
# Use recent broker-time events, comfortably inside the store and changelog retention window.
start=((int(time.time())//300)-1)*300000
with worker('windows',tag,60):
    send([(inp,"east",name,start+1000*t) for name,t in (("A104",10),("B205",20),("C306",30))])
    rec=read(out,3,count)
    assert [x[1] for x in rec]==[1,2,3] and len({x[0] for x in rec})==1,rec
    key=rec[0][0]
    wait_for(3)
    print("BEFORE RESTART | region east window count=3 | saved next input offset=3",flush=True)
state=[q for q in client.list_topics(timeout=10).topics if q.startswith(tag) and q.endswith('region-window-counts-changelog')]
assert len(state)==1,state
lo,hi=watermarks(state[0])
assert hi-lo>=3,(state,lo,hi)
print("RECOVERY SETUP | fresh local state directory | same application ID",flush=True)
print(f"BROKER STATE | changelog has {hi-lo} entries | no old source events republished",flush=True)
baseline=watermarks(out)[1]
assert baseline==3 and committed()==3,(baseline,committed())
with worker('windows',tag,60) as reported:
    assert any('RESTORE READ | store=region-window-counts' in r for r in reported),reported[-12:]
    assert committed()==3
    send([(inp,"east","D407",start+40000)])
    after=read(out,1,count,baseline)
    assert after==[(key,4)],after
    wait_for(4)
    print("AFTER RESTART | one new event | region east count: 3 -> 4 | saved next input offset=4",flush=True)
print("PASS | changelog restore verified without rereading the first 3 source records",flush=True)
