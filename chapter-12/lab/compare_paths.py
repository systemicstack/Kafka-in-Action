"""Compare two live applications using the same Kafka input. New topic names isolate each run."""
from pathlib import Path
from tempfile import TemporaryDirectory
from subprocess import run, Popen, PIPE, STDOUT
from threading import Thread, Event
from urllib.request import Request, urlopen
import json, os, struct, sys, time, uuid

lab = Path(__file__).resolve().parent
support = lab.parents[1] / 'workbench/streams'
sys.path.insert(0,str(support))
from confluent_kafka import Consumer, TopicPartition
from live_tools import make_topics, send, watermarks, server

def read(topic, total, decode, start=0):
    c = Consumer({**server, "group.id": topic+"-lesson-check", "enable.auto.commit": False})
    c.assign([TopicPartition(topic,0,start)])
    deadline = time.monotonic()+18
    rows=[]
    try:
        while len(rows)<total and time.monotonic()<deadline:
            m = c.poll(.3)
            if m is not None and not m.error():
                rows.append((m.key().decode() if m.key() is not None else None,decode(m.value())))
        assert len(rows)==total, (topic,rows)
        return rows
    finally: c.close()

tag = 'm12-' + uuid.uuid4().hex[:6] + '-'
raw, ja, jc, sa, sc = [tag+n for n in ('raw','java-accepted','java-count','sql-accepted','sql-count')]
safe = tag.replace('-', '_')
def ksql(sql):
    body = json.dumps({'ksql':sql,'streamsProperties':{'ksql.streams.auto.offset.reset':'earliest'}}).encode()
    req = Request('http://127.0.0.1:18088/ksql',body,{'Content-Type':'application/vnd.ksql.v1+json'})
    with urlopen(req,timeout=24) as res: return json.load(res)

make_topics(raw,ja,jc)
source = (lab/'compare.sql').read_text().format(stream=safe+'input',accepted=safe+'accepted',
           counts=safe+'counts',raw=raw,sql_accepted=sa,sql_count=sc)
print('SQL DECLARATION | existing topic -> typed SQL stream')
print('SQL FILTER | persistent WHERE STATUS = ACCEPT -> independent topic')
print('SQL GROUP | persistent GROUP BY REGION with COUNT(*) -> keyed table')
ksql(source)
classpath = (support/'target/classpath.txt').read_text().strip()
with TemporaryDirectory(prefix='kafka-e12-') as tmp:
    run(['javac','-cp',classpath,'-d',tmp,str(lab/'CompareOrders.java')],check=True)
    app = Popen(['java','-cp',tmp+os.pathsep+classpath,'CompareOrders',tag,tmp],
                stdout=PIPE,stderr=STDOUT,text=True)
    ready = Event()
    def state():
        for line in app.stdout:
            if line.startswith('JAVA STATE |'):
                if 'RUNNING' in line: ready.set()
                print(line.strip(),flush=True)
    Thread(target=state,daemon=True).start()
    try:
        if not ready.wait(45): raise RuntimeError('Kafka Streams did not start')
        fixture = [('A104','east','ACCEPT'),('B205','west','REVIEW'),('C306','east','ACCEPT')]
        send([(raw,k,json.dumps({'id':k,'region':r,'status':q}),None) for k,r,q in fixture])
        print('INPUT ORDERS | A104 accept, B205 review, C306 accept')
        def fields(rows):return [next(str(v) for k,v in d.items() if k.lower()=='id') for _,d in rows]
        left = fields(read(ja,2,json.loads))
        right = fields(read(sa,2,json.loads))
        assert left==right==['A104','C306'],(left,right)
        print('JAVA ACCEPTED | ' + ', '.join(left))
        print('SQL ACCEPTED  | ' + ', '.join(right))
        def latest(topic, decoder):
            limit = time.monotonic()+18
            while time.monotonic()<limit:
                first,end = watermarks(topic)
                if end > first:
                    rows = dict(read(topic,end-first,decoder,start=first))
                    if rows.get('east')==2: return rows
                time.sleep(.25)
            raise RuntimeError('expected latest regional count was not produced')
        jcount = latest(jc,lambda v:struct.unpack('>q',v)[0])
        scount = latest(sc,lambda v:next(int(n) for k,n in json.loads(v).items() if k.lower()=='total'))
        assert jcount==scount=={'east':2},(jcount,scount)
        print('JAVA COUNT | east=2 | latest materialized value')
        print('SQL COUNT  | east=2 | latest materialized value')
        print('PASS | identical accepted IDs and final region count; outputs are separate topics')
    finally:
        app.terminate()
        app.wait(timeout=15)
