"""Stop and restart the isolated Connect worker around one appended input row."""
import json
from pathlib import Path
import subprocess as sp
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import uuid
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

worker="kafka-series-workbench-connect-1"
endpoint="http://127.0.0.1:18083"
server={"bootstrap.servers":"127.0.0.1:19195"}
lab=Path(__file__).resolve().parents[2]/"workbench/connect-data"
tag="m09-restart-"+uuid.uuid4().hex[:7]
source,sink,topic=(tag+"-"+s for s in ("source","sink","orders"))
inp,out=lab/(tag+"-source.txt"),lab/(tag+"-sink.txt")
def api(path, method="GET", body=None):
    req=Request(endpoint+path,data=json.dumps(body).encode() if body is not None else None,method=method,headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=5) as resp:
        payload=resp.read()
        return json.loads(payload) if payload else None
def docker(*a):
    return sp.check_output(["docker",*a],text=True,timeout=25).strip()
def wait(fn):
    stop=time.monotonic()+48
    while time.monotonic()<stop:
        try:
            r=fn()
            if r:return r
        except HTTPError as e:
            if e.code not in (404,409,503):raise
        except (URLError, TimeoutError, ConnectionError):pass
        time.sleep(.36)
    raise TimeoutError("Connect state did not reach the expected result")
def healthy():
    x=[api(f"/connectors/{name}/status") for name in (source,sink)]
    return all(i["connector"]["state"]=="RUNNING" and i["tasks"] and all(t["state"]=="RUNNING" for t in i["tasks"]) for i in x)
def lines():
    return out.read_text().splitlines() if out.exists() else []
def checkpoint():
    d=api(f"/connectors/{source}/offsets")["offsets"]
    return next((x["offset"]["position"] for x in d if "position" in x.get("offset",{})),None)
def start_time():
    return docker("inspect","--format","{{.State.StartedAt}}",worker)
def sink_checkpoint():
    c=Consumer({**server,"group.id":"connect-"+sink,"enable.auto.commit":False})
    try:return c.committed([TopicPartition(topic,0)],timeout=6)[0].offset
    finally:c.close()
assert docker("inspect","--format","{{index .Config.Labels \"com.docker.compose.project\"}}",worker)=="kafka-series-workbench"
assert not api("/connectors"),"Worker is not idle; do not stop another lab's connectors."
admin=AdminClient(server)
for f in admin.create_topics([NewTopic(topic,1,1)]).values():f.result(15)
inp.write_text("A104\nB205\n")
created=[]
try:
    for name,kind in ((sink,"Sink"),(source,"Source")):
        c={"connector.class":f"org.apache.kafka.connect.file.FileStream{kind}Connector","tasks.max":"1",
           "file":f"/workbench/data/{(inp if kind=='Source' else out).name}",
           ("topic" if kind=="Source" else "topics"):topic}
        api("/connectors","POST",{"name":name,"config":c});created.append(name)
    wait(healthy)
    wait(lambda:lines()==["A104","B205"])
    saved=wait(lambda:checkpoint() if checkpoint()==inp.stat().st_size else None)
    wait(lambda:sink_checkpoint()==2)
    print(f"BEFORE STOP | source file position={saved} bytes | sink next offset=2 | rows=A104, B205",flush=True)
    started=start_time()
    assert set(api("/connectors"))==set(created),"An unrelated connector appeared; abort restart."
    print("WORKER COMMAND | docker stop <isolated-connect-worker>",flush=True)
    docker("stop","--time","12",worker)
    assert docker("inspect","--format","{{.State.Running}}",worker)=="false"
    with inp.open("a") as f:f.write("C306\n")
    assert lines()==["A104","B205"]
    print("WHILE STOPPED | appended C306 at source | sink still has 2 rows",flush=True)
    print("WORKER COMMAND | docker start <same-worker>",flush=True)
    docker("start",worker)
    wait(healthy)
    assert started!=start_time()
    print("AFTER START | new worker process | same connector names | both tasks RUNNING",flush=True)
    wait(lambda:lines()==["A104","B205","C306"])
    wait(lambda:sink_checkpoint()==3)
    new_saved=wait(lambda:checkpoint() if checkpoint()==inp.stat().st_size else None)
    assert new_saved>saved and lines()==["A104","B205","C306"]
    print(f"RESUMED | source file position={new_saved} bytes | sink next offset=3 | rows=A104, B205, C306",flush=True)
    print("PASS | C306 arrived once in this controlled restart; no prior row replayed",flush=True)
finally:
    if docker("inspect","--format","{{.State.Running}}",worker)=="false":
        docker("start",worker)
        wait(lambda:api("/"))
    for name in created: api(f"/connectors/{name}","DELETE")
