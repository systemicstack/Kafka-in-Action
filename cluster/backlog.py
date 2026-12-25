"""Kafka consumer position and work-rate examples on disposable Orders topics."""
import argparse, json, threading, time
from collections import Counter
from confluent_kafka import Consumer, KafkaException, TopicPartition
from probe import producer, send, make, mint, note

BOOT='127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393'
def consumer(group, group_member=False):
 cfg={'bootstrap.servers':BOOT,'group.id':group,'auto.offset.reset':'earliest',
      'enable.auto.commit':False,'log_level':0,'partition.assignment.strategy':'range'}
 if group_member:cfg.update({'session.timeout.ms':6000,'heartbeat.interval.ms':1800})
 return Consumer(cfg)

def supply(p,topic,start,count):
 out=[]
 for i in range(start,start+count):
  for part in (0,1):
   event=f'P{part}-{i:02d}'
   p.produce(topic,key=event,value=json.dumps({'event_id':event}),partition=part,
             on_delivery=lambda err,msg:out.append((err,msg)))
 p.flush(7)
 assert len(out)==count*2 and not any(err for err,_ in out)

def owners(topic):
 """Wait for two real group members to split the same two partitions."""
 group=topic+'-group-layout';stop=threading.Event();assignments={}; crit=threading.Lock()
 def serve(label):
  c=consumer(group,True)
  def assigned(_,parts):
   with crit: assignments[label]=[p.partition for p in parts]
  def revoked(_,parts):
   with crit: assignments[label]=[]
  try:
   c.subscribe([topic],on_assign=assigned,on_revoke=revoked)
   while not stop.is_set():c.poll(.15)
  finally:c.close()
 a=threading.Thread(target=serve,args=('Worker A',))
 b=threading.Thread(target=serve,args=('Worker B',))
 a.start()
 def expect(n):
  t=time.monotonic()+14
  while time.monotonic()<t:
   with crit: state={k:list(v) for k,v in assignments.items() if v}
   if len(state)==n and sorted(p for xs in state.values() for p in xs)==[0,1]:return state
   time.sleep(.1)
  raise RuntimeError('Did not see the expected group assignment')
 try:
  note('ONE MEMBER',str(expect(1)))
  b.start()
  note('TWO MEMBERS',str(expect(2)))
 finally:
  stop.set()
  a.join()
  if b.ident:b.join()

def observe(topic,c,part,seconds,delay):
 c.assign([TopicPartition(topic,part)])
 done=[]; deadline=time.monotonic()+seconds
 while time.monotonic()<deadline:
  msg=c.poll(.05)
  if msg and not msg.error():
   if delay:time.sleep(delay)
   done.append(json.loads(msg.value())['event_id'])
   c.commit(message=msg,asynchronous=False)
 _,high=c.get_watermark_offsets(TopicPartition(topic,part),timeout=5,cached=False)
 pos=c.committed([TopicPartition(topic,part)],timeout=4)[0].offset
 assert pos>=0
 return (len(done),high-pos)

def compare(mode):
 topic=mint(13);make(topic,n=2);p=producer()
 if mode=='repair':owners(topic)
 c=consumer(topic+'-offset-evidence')
 try:
  supply(p,topic,0,8)
  base=[observe(topic,c,k,.9,0) for k in (0,1)]
  note('BASELINE',f'Input P0/P1 = 8 each; completed {base[0][0]}/{base[1][0]}; lag {base[0][1]}/{base[1][1]}')
  assert base==[(8,0),(8,0)],base
  if mode=='baseline':
   note('PASS','same 0.9-second measurement window per partition');return
  supply(p,topic,8,8)
  slow=[observe(topic,c,0,.9,0),observe(topic,c,1,.9,.32)]
  note('P0 HEALTHY',f'8 arrivals; {slow[0][0]} completed; Kafka lag {slow[0][1]}')
  note('P1 DELAYED',f'8 arrivals; {slow[1][0]} completed; Kafka lag {slow[1][1]}')
  assert slow[0]==(8,0) and 0<slow[1][0]<8 and slow[1][1]>0,slow
  if mode in ('repair','regression'):
   if mode=='repair':
    note('ASSIGNMENT LIMIT','one worker still owns P1; the injected wait is in the processing step')
   else: note('CHECK DETECTED SLOWDOWN','P1 lag > 0; same input and observation window as healthy run')
   supply(p,topic,16,8)
   fix=[observe(topic,c,k,.9,0) for k in (0,1)]
   note('REMOVED DELAY',f'8 new arrivals to each; P1 completed {fix[1][0]}; lag {fix[1][1]}')
   assert fix[1]==(8+slow[1][1],0),fix
  note('PASS','counts and committed positions distinguish the controlled conditions')
 finally:c.close()

def retry():
 topic=mint(13);make(topic,n=2);results=topic+'-results';make(results,n=1)
 p=producer();supply(p,topic,0,2)
 c=consumer(topic+'-attempt'); v=consumer(topic+'-verify')
 try:
  seen=set();attempts=Counter()
  c.assign([TopicPartition(topic,1,0)])
  for offset in [0,0,1]:
   c.seek(TopicPartition(topic,1,offset)) if attempts else None
   msg=c.poll(4); assert msg and not msg.error() and msg.offset()==offset
   eid=json.loads(msg.value())['event_id'];attempts[eid]+=1
   if eid in seen:
    note('REPEATED ATTEMPT',f'{eid} attempt {attempts[eid]}; output skipped by the fixture’s ID check'); continue
   seen.add(eid); [(err,_)]=send(results,[eid],p);assert not err
  v.assign([TopicPartition(results,0,0)])
  observed=[]
  while len(observed)<len(seen):
   msg=v.poll(4);assert msg and not msg.error()
   observed.append(msg.key().decode())
  note('OUTPUT IDS',', '.join(observed))
  assert sum(attempts.values())==3 and len(observed)==2 and set(observed)==seen
  assert v.get_watermark_offsets(TopicPartition(results,0),timeout=4)==(0,2)
  note('PASS','three attempts and two unique output records in this fixture')
 finally:c.close();v.close()
if __name__=='__main__':
 arg=argparse.ArgumentParser()
 arg.add_argument('scenario',choices=['baseline','slowdown','skew','repair','retry','regression'])
 mode=arg.parse_args().scenario
 retry() if mode=='retry' else compare(mode)
