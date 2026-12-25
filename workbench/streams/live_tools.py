from contextlib import contextmanager
from pathlib import Path
from subprocess import Popen,PIPE
from tempfile import TemporaryDirectory
from threading import Thread,Event
import time
from confluent_kafka import Consumer,Producer,TopicPartition
from confluent_kafka.admin import AdminClient,NewTopic
base=Path(__file__).resolve().parent
server={'bootstrap.servers':'127.0.0.1:19195'}
client=AdminClient(server)

def make_topics(*names):
    for name,f in client.create_topics([NewTopic(n,1,1) for n in names]).items():
        f.result(15)
        print(f'TOPIC | {name}')

@contextmanager
def worker(mode,prefix,grace=0):
    target=base/'target'
    cp=str(target/'classes')+':'+(target/'classpath.txt').read_text().strip()
    with TemporaryDirectory(prefix='systemic-streams-') as state:
        ready=Event()
        tail=[]
        p=Popen(['java','-cp',cp,'LiveLesson',mode,prefix,state,str(grace)],stdout=PIPE,stderr=PIPE,text=True)
        def output(f):
            for line in f:
                if line.startswith('STREAMS STATE') or line.startswith('RESTORE READ'):
                    print(line.strip(),flush=True)
                    if line.strip().endswith(' -> RUNNING'):ready.set()
                if line.startswith('RESTORE READ') or not line.startswith('STREAMS STATE'):tail.append(line.strip())
        ts=[Thread(target=output,args=(f,),daemon=True) for f in (p.stdout,p.stderr)]
        for t in ts:t.start()
        try:
            if not ready.wait(62):raise RuntimeError(tail[-18:])
            yield tail
        finally:
            p.terminate()
            try:p.wait(13)
            except Exception:p.kill();p.wait()
            for t in ts:t.join(1)

def send(rows):
    p=Producer(server);errors=[]
    for topic,key,value,ts in rows:
        kw={'timestamp':ts} if ts is not None else {}
        p.produce(topic,key=key,value=value,partition=0,on_delivery=lambda e,m:errors.append(str(e)) if e else None,**kw)
    assert p.flush(15)==0 and not errors,errors

def read(topic,total,decoder=lambda x:x.decode(),start=0):
    c=Consumer({**server,'group.id':topic+'-reader','enable.auto.commit':False})
    c.assign([TopicPartition(topic,0,start)])
    deadline=time.monotonic()+18
    out=[]
    try:
        while len(out)<total and time.monotonic()<deadline:
            m=c.poll(.35)
            if m is not None and not m.error():out.append((m.key().decode(),decoder(m.value())))
        assert len(out)==total,(topic,out)
        return out
    finally:c.close()

def watermarks(topic):
    c=Consumer({**server,'group.id':topic+'-watermark'})
    try:return c.get_watermark_offsets(TopicPartition(topic,0),timeout=7)
    finally:c.close()
