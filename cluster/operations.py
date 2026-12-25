"""Repeatable local Kafka cluster evidence for Episodes 14–16."""
import argparse, collections, json, re, subprocess, time
from probe import (BOOT, DC, Consumer, TopicPartition, call, cli, make, mint, note, producer,
                   send, topic_row, view, wait)

def quorum():
 raw=cli('metadata-quorum','--bootstrap-server',BOOT,'describe','--status')
 f={k:v.strip() for k,v in re.findall(r'^([^:\n]+):\s*(.*)$',raw,re.M)}
 assert int(f['LeaderId']) in {101,102,103}
 voters=json.loads(f['CurrentVoters'])
 ids=[v['id'] if isinstance(v,dict) else v for v in voters]
 assert set(ids)=={101,102,103}
 note('METADATA QUORUM',f'leader={f["LeaderId"]}; voters={ids}; high watermark={f["HighWatermark"]}')
 return raw

def roles(which):
 t=mint(14);make(t,n=2,assigned='1:2:3,2:3:1')
 if which=='placement':
  rows=topic_row(t)
  assert len(rows)==2 and [x['replicas'] for x in rows]==[[1,2,3],[2,3,1]]
  view('ASSIGNMENT',rows)
 elif which=='map':
  ids=cli('broker-api-versions','--bootstrap-server',BOOT)
  broker_ids=sorted(set(map(int,re.findall(r'\(id:\s*(\d+)',ids))))
  assert set(broker_ids)>={1,2,3}
  note('BROKER LISTENER',f'registered broker IDs {broker_ids}')
  quorum()
 elif which=='quorum':
  quorum()
  raw=cli('metadata-quorum','--bootstrap-server',BOOT,'describe','--replication')
  lines=[line for line in raw.splitlines() if re.match(r'^\s*(?:101|102|103)\b',line)]
  assert len(lines)>=3
  for row in lines:
   cols=row.split()
   note('VOTER PROGRESS',f'controller {cols[0]}; log end {cols[2]}; lag {cols[3]}; {cols[-1]}')
 elif which in ('signatures','diagnosis'):
  had=topic_row(t);view('DATA PATH BEFORE',had)
  # Stop one broker, not a controller. On this lab, a replica can become leader.
  old=had[0]['leader'];svc=f'b{old}'
  call([*DC,'stop',svc],timeout=35)
  surv=f'b{next(i for i in [1,2,3] if i!=old)}'
  try:
   def changed():
    rows=topic_row(t,surv)
    return rows if rows[0]['leader']>=0 and rows[0]['leader']!=old else None
   view('BROKER LOSS',wait(changed,36))
   # Query quorum through the controller listener, independent of the failed broker.
   raw=cli('metadata-quorum','--bootstrap-controller','c1:9093','describe','--status',service='c1')
   leader=re.search(r'^LeaderId:\s*(\d+)',raw,re.M)
   assert leader and int(leader[1]) in {101,102,103}
   note('CONTROLLER STILL ACTIVE',leader[1])
  finally: call([*DC,'start',svc],timeout=35)
  if which=='diagnosis':
   def ready():
    rr=topic_row(t,surv)
    return rr if all(set(r['replicas'])==set(r['isr']) for r in rr) else None
   view('RECOVERY',wait(ready,45))
   [(err,msg)]=send(t);assert err is None,err
   note('KNOWN RECORD',f'A104 acknowledged at offset {msg.offset()}')
 note('PASS','observed local Kafka cluster state')

def replica_snapshot(which):
 t=mint(15);make(t,assigned='1:2:3',min_isr=2)
 first=topic_row(t);assert len(first[0]['isr'])==3
 [(err,msg)]=send(t);assert err is None,err
 view('REPLICATED ORDERS',first)
 note('MARKER',f'A104 at offset {msg.offset()}')
 if which=='verified':
  [(err,msg)]=send(t,['Recovery-check']);assert err is None,err
  c=Consumer({'bootstrap.servers':'127.0.0.1:19391','group.id':t+'-recovery',
             'auto.offset.reset':'earliest','log_level':0})
  try:
   c.assign([TopicPartition(t,0,0)])
   keys=[]
   while len(keys)<2:
    m=c.poll(6);assert m and not m.error()
    keys.append(m.key().decode())
   assert keys==['A104','Recovery-check'],keys
   note('READ VERIFIED',', '.join(keys))
  finally:c.close()
 note('PASS','observed replication and marker evidence within this fixture')

def connection():
 c=Consumer({'bootstrap.servers':'127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393',
             'group.id':f'{mint(16)}-audit','enable.auto.commit':False,'log_level':0})
 return c

def traffic(topic):
 p=producer(); outcomes=[]
 for part,count in enumerate((8,2,2)):
  for idx in range(count):
   k=f'P{part}-{idx}'
   p.produce(topic,k,key=k,partition=part,on_delivery=lambda err,m:outcomes.append((err,m)))
 p.flush(8);assert len(outcomes)==12 and all(not e for e,_ in outcomes)
 return collections.Counter(m.partition() for _,m in outcomes)

def move_fixture(t,execute):
 rows=topic_row(t);r=next(r for r in rows if r['partition']==0)
 assert r['replicas']==[1,2,3]
 plan=json.dumps({'version':1,'partitions':[{'topic':t,'partition':0,'replicas':[1,4,3],'log_dirs':['any','any','any']}]})
 note('CURRENT ASSIGNMENT','P0 replicas 1,2,3')
 note('CANDIDATE ASSIGNMENT','P0 replicas 1,4,3; same partition and replica count')
 if not execute:return
 w=[*DC,'exec','-T','b1','sh','-c',f'cat > /tmp/{t}.json']
 subprocess.run(w,input=plan,text=True,check=True)
 file=f'/tmp/{t}.json'
 cli('reassign-partitions','--bootstrap-server',BOOT,'--reassignment-json-file',file,'--execute')
 def ready():
  r=topic_row(t)[0]
  return r if r['replicas']==[1,4,3] and set(r['isr'])=={1,4,3} else None
 view('VERIFIED DESTINATION',[wait(ready,50)])
 assert 'completed' in cli('reassign-partitions','--bootstrap-server',BOOT,'--reassignment-json-file',file,'--verify').lower()

def balance(which):
 t=mint(16); make(t,n=3,assigned='1:2:3,2:3:1,3:1:2')
 old=traffic(t)
 view('BEFORE',topic_row(t));note('RECORD COUNTS',str(sorted(old.items())))
 if which=='candidate':
  move_fixture(t,False);note('NOT EXECUTED','comparison only')
 elif which in ('skew','reconcile'):
  move_fixture(t,True);view('AFTER',topic_row(t))
 elif which=='broker-added':
  # Ensure the spare is registered. Topic observations use established broker IDs.
  call([*DC,'up','-d','b4'],timeout=40)
  assert wait(lambda:'id: 4' in cli('broker-api-versions','--bootstrap-server',BOOT))
  note('NEW BROKER','Broker 4 registered')
  rr=topic_row(t);assert all(4 not in r['replicas'] for r in rr)
  view('UNCHANGED ASSIGNMENTS',rr)
 if which in ('baseline','skew','reconcile'):
  c=connection()
  try:
   c.assign([TopicPartition(t,n,0) for n in range(3)])
   got=collections.Counter()
   while sum(got.values())<12:
    msg=c.poll(5);assert msg and not msg.error()
    assert msg.key().decode().startswith(f'P{msg.partition()}-')
    got[msg.partition()]+=1
   assert got==old
   note('GROUP WORKLOAD','; '.join(f'P{k}={got[k]}' for k in sorted(got)))
  finally:c.close()
 note('PASS','placement, partition routing, and workload are separate checks')

if __name__=='__main__':
 p=argparse.ArgumentParser()
 p.add_argument('episode',type=int,choices=[14,15,16]);p.add_argument('case');a=p.parse_args()
 {14:roles,15:replica_snapshot,16:balance}[a.episode](a.case)
