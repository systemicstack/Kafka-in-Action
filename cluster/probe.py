"""Run small, local, verifiable Kafka 4.2 teaching fixtures on the isolated Compose project."""
import argparse, collections, json, re, subprocess, sys, tempfile, time, uuid
from pathlib import Path
HERE=Path(__file__).resolve().parent
DC=['docker','compose','-f',str(HERE/'compose.json')]
BOOT='b1:29092'
from confluent_kafka import Consumer, Producer, TopicPartition

def call(args, timeout=36, checked=True):
 p=subprocess.run(args,capture_output=True,text=True,timeout=timeout)
 if checked and p.returncode:raise RuntimeError(f'{args}: {p.stderr.strip()}')
 return p

def cli(tool,*args,service='b1',timeout=36):
 return call([*DC,'exec','-T',service,'/opt/kafka/bin/kafka-'+tool+'.sh',*args],timeout).stdout

def mint(ep):return f'e{ep}-orders-{uuid.uuid4().hex[:6]}'

def make(topic,n=1,rf=3,assigned=None,min_isr=1):
 args=['--bootstrap-server',BOOT,'--create','--topic',topic,'--config',f'min.insync.replicas={min_isr}']
 args+=['--replica-assignment',assigned] if assigned else ['--partitions',str(n),'--replication-factor',str(rf)]
 cli('topics',*args)

def topic_row(topic,service='b1'):
 raw=cli('topics','--bootstrap-server',service+':29092','--describe','--topic',topic,service=service,timeout=18)
 rows=[]
 for line in raw.splitlines():
  m=re.search(r'Partition:\s*(\d+)\s+Leader:\s*(-?\d+)\s+Replicas:\s*([\d,]+)\s+Isr:\s*([\d,]*)',line,re.I)
  if m:
   n,leader,replicas,isr=m.groups()
   rows.append(dict(partition=int(n),leader=int(leader),replicas=list(map(int,replicas.split(','))),isr=list(map(int,isr.split(','))) if isr else []))
 if not rows:raise RuntimeError(raw)
 return rows

def view(label,rows):
 for r in rows:
  s=lambda z:','.join(map(str,z)) or 'none'
  print(f'{label} | P{r["partition"]} leader={r["leader"]} replicas={s(r["replicas"])} ISR={s(r["isr"])}',flush=True)

def producer(boot='127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393',extra=None):
 return Producer({'bootstrap.servers':boot,'acks':'all','enable.idempotence':True,'message.timeout.ms':7200,
                  'log_level':0,**(extra or {})})

def send(topic,keys=('A104',),p=None):
 p=p or producer()
 events=[]
 for k in keys:
  p.produce(topic,key=k,value=json.dumps({'order_id':k,'region':'east'}),on_delivery=lambda err,msg:events.append((err,msg)))
 p.flush(9)
 assert len(events)==len(keys),events
 return events

def wait(check,timeout=28):
 end=time.monotonic()+timeout;last=None
 while time.monotonic()<end:
  try:
   last=check()
   if last:return last
  except (RuntimeError,subprocess.TimeoutExpired) as e:last=e
  time.sleep(.55)
 raise RuntimeError(f'Expected Kafka state was not observed: {last}')

def note(label,msg):print(f'{label} | {msg}',flush=True)

def live_demo():
 topic=mint(13);make(topic,n=2); result=topic+'-results';make(result,n=2)
 base=Path(__file__).resolve().parent/'streams'
 cp=str(base/'target/classes')+':'+(base/'target/classpath.txt').read_text().strip()
 java=['java','-cp',cp,'OrderEnrichment','live',topic,result]
 with tempfile.TemporaryFile() as log:
  app=subprocess.Popen(java,stdout=log,stderr=log)
  try:
   note('FIXTURE','Orders input and enriched output are separate live topics')
   [(err,msg)]=send(topic);assert err is None,err
   note('LIVE INPUT',f'{msg.key().decode()} at partition {msg.partition()}, offset {msg.offset()}')
   client=Consumer({'bootstrap.servers':'127.0.0.1:19391','group.id':topic+'-verify','enable.auto.commit':False,'log_level':0,'auto.offset.reset':'earliest'})
   try:
    client.subscribe([result]);end=time.monotonic()+30
    while time.monotonic()<end:
     m=client.poll(1)
     if m and not m.error():
      v=m.value().decode()
      assert m.key()==b'A104' and json.loads(v)=={'order_id':'A104','region':'east','lane':'accepted'},v
      note('LIVE OUTPUT',f'A104 at {result}')
      note('MATCHED FIELDS','order_id=A104, region=east, lane=accepted')
      note('PASS','actual broker publish and Kafka Streams output agree')
      return
    raise RuntimeError('No enriched order received')
   finally:client.close()
  except BaseException:
   log.seek(0); print(log.read().decode(errors='replace'),file=sys.stderr);raise
  finally:
   app.terminate()
   try:app.wait(12)
   except subprocess.TimeoutExpired:app.kill();app.wait()

def leader_views():
 topic=mint(14);make(topic,n=2,rf=3)
 rows=topic_row(topic)
 status=cli('metadata-quorum','--bootstrap-controller','c1:9093','describe','--status',service='c1')
 leader=re.search(r'^LeaderId:\s*(\d+)',status,re.M)
 assert leader and int(leader[1]) in {101,102,103} and all(r['leader'] in {1,2,3} for r in rows)
 view('PARTITION LEADER',rows);note('QUORUM LEADER','controller '+leader[1])
 note('PASS','these are separate role checks on the same cluster')

def durability():
 topic=mint(15);make(topic,assigned='1:2:3',min_isr=2)
 before=topic_row(topic);assert len(before[0]['isr'])==3
 leader=before[0]['leader'];control='b'+str(next(i for i in [1,2,3] if i!=leader))
 stopped=[]
 try:
  view('BEFORE STOP',before)
  call([*DC,'stop','b'+str(leader)],timeout=30);stopped.append(leader);note('STOPPED',f'broker {leader}; controllers unchanged')
  def after_loss():
   rows=topic_row(topic,control)
   return rows if rows[0]['leader'] not in (leader,-1) and len(rows[0]['isr'])==2 else None
  moved=wait(after_loss,42);view('AFTER FAILOVER',moved)
  [(err,m)]=send(topic,('A104-after-failover',));assert err is None,err
  note('WRITE WITH TWO ISR',f'acknowledged at offset {m.offset()}')
  survivor=moved[0]['leader'];follower=next(x for x in moved[0]['isr'] if x!=survivor)
  call([*DC,'stop','b'+str(follower)],timeout=30);stopped.append(follower)
  def one_isr():
   r=topic_row(topic,'b'+str(survivor));return r if r[0]['isr']==[survivor] else None
  low=wait(one_isr,42);view('BELOW WRITE FLOOR',low)
  [(err,m)]=send(topic,('B205-below-floor',));assert err is not None
  note('WRITE BELOW FLOOR',err.name()+'; no success acknowledgment')
  call([*DC,'start','b'+str(follower)]);stopped.remove(follower)
  def follower_back():
   r=topic_row(topic,'b'+str(survivor));return r if follower in r[0]['isr'] else None
  recovered=wait(follower_back,45);view('AFTER CATCH-UP',recovered)
  [(err,m)]=send(topic,('C306-recovery',));assert err is None,err
  note('WRITE AFTER RECOVERY',f'acknowledged at offset {m.offset()}')
  note('PASS','the configured write floor was unchanged throughout')
 finally:
  if stopped:call([*DC,'start',*('b'+str(x) for x in stopped)],timeout=30)

def keyed_routes():
 left=mint(16);right=mint(16);make(left,n=2);make(right,n=4)
 keys=[f'order-{n}' for n in range(1,33)]
 # librdkafka uses murmur2_random for a Java-compatible hash on non-null keys.
 p=producer(extra={'partitioner':'murmur2_random'})
 def locations(t):
  ans=send(t,keys,p);assert all(e is None for e,m in ans)
  return {m.key().decode():m.partition() for e,m in ans}
 a,b=locations(left),locations(right)
 changed=[k for k in keys if a[k]!=b[k]]
 same=[k for k in keys if a[k]==b[k]]
 assert changed and same
 note('CONTROL','same serialized keys and producer partitioner; fresh 2- and 4-partition topics')
 for k in changed[:2]+same[:2]:
  note('OBSERVED KEY',f'{k}: P{a[k]} → P{b[k]}; '+('changed' if a[k]!=b[k] else 'same'))
 note('PASS',f'{len(changed)} of {len(keys)} test keys changed destination; old records were not moved')

def metadata_and_record():
 topic=mint(14);make(topic,n=2)
 view('TOPIC CREATED',topic_row(topic))
 [(err,m)]=send(topic);assert err is None,err
 note('RECORD ACK',f'A104 partition={m.partition()} offset={m.offset()}')
 note('PASS','topic metadata existed before the separate record write')

def controller_majority():
 def status():
  return cli('metadata-quorum','--bootstrap-server',BOOT,'describe','--status',timeout=18)
 before=status()
 active=re.search(r'^LeaderId:\s*(\d+)',before,re.M)
 assert active and int(active[1]) in (101,102,103)
 # Stop a single nonleader so the remaining authority is clear.
 down=next(k for k in (101,102,103) if k!=int(active[1]))
 svc='c'+str(down-100)
 note('QUORUM BEFORE',f'leader={active[1]}, voters=101,102,103')
 call([*DC,'stop',svc],timeout=28)
 try:
  note('CONTROLLER STOPPED',str(down))
  t=mint(14);make(t,n=1)
  result=status()
  after=re.search(r'^LeaderId:\s*(\d+)',result,re.M)
  assert after and int(after[1])!=down
  note('LIVE CONTROLLER LEADER',after[1])
  view('METADATA CHANGE COMPLETED',topic_row(t))
  note('PASS','topic creation completed while one out of three controller voters was stopped')
 finally:call([*DC,'start',svc],timeout=25)

def move_one():
 topic=mint(16);make(topic,assigned='1:2:3')
 a=topic_row(topic)[0];view('BEFORE MOVE',[a])
 plan=json.dumps({'version':1,'partitions':[{'topic':topic,'partition':0,'replicas':[1,4,3],'log_dirs':['any','any','any']}]})
 call([*DC,'up','-d','b4'],timeout=40)
 def spare_ready():
  try:
   return 'id: 4' in cli('broker-api-versions','--bootstrap-server',BOOT,timeout=13)
  except RuntimeError:return False
 wait(spare_ready,45)
 view('AFTER NEW BROKER',[topic_row(topic)[0]])
 assert topic_row(topic)[0]['replicas']==[1,2,3]
 c=[*DC,'exec','-T','b1','sh','-c','cat > /tmp/e16-plan.json']
 subprocess.run(c,input=plan,text=True,check=True)
 note('REVIEWED MOVE','P0 replicas 1,2,3 → 1,4,3; replication factor stays three')
 cli('reassign-partitions','--bootstrap-server',BOOT,'--reassignment-json-file','/tmp/e16-plan.json','--execute',timeout=28)
 def verify():
  rows=topic_row(topic)
  return rows if rows[0]['replicas']==[1,4,3] and set(rows[0]['isr'])=={1,4,3} else None
 b=wait(verify,50)
 result=cli('reassign-partitions','--bootstrap-server',BOOT,'--reassignment-json-file','/tmp/e16-plan.json','--verify',timeout=25)
 assert 'completed' in result.lower(),result
 view('VERIFIED PLACEMENT',b)
 note('PASS','only one disposable partition moved; replica count and input topic routing were unchanged')

if __name__=='__main__':
 p=argparse.ArgumentParser()
 p.add_argument('scenario',choices=['live','leaders','metadata','majority','durability','keys','move'])
 key=p.parse_args().scenario
 {'live':live_demo,'leaders':leader_views,'metadata':metadata_and_record,'majority':controller_majority,'durability':durability,'keys':keyed_routes,'move':move_one}[key]()
