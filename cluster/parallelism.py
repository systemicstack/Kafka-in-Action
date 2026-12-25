"""Compare assignments and actual completion in two disposable Kafka fixtures."""
import collections, threading, time
from confluent_kafka import Consumer
from probe import make, mint, note, producer
def fixture(n):
 t=mint(16);make(t,n=n)
 p=producer(); delivered=[]
 for i in range(18):
  p.produce(t,value=f'order-{i}',key=f'order-{i}',partition=i%n,on_delivery=lambda e,m:delivered.append(e))
 p.flush(8);assert len(delivered)==18 and not any(delivered)
 lock=threading.Lock();stop=threading.Event();observed={};counts=collections.Counter();ready=threading.Event()
 # Subscribe with delivery paused via the assignment callback until the test starts.
 def stable_worker(name):
  cfg={'bootstrap.servers':'127.0.0.1:19391','group.id':t+'-workers',
    'auto.offset.reset':'earliest','session.timeout.ms':6000,'heartbeat.interval.ms':1800,
    'enable.auto.commit':False,'log_level':0,'partition.assignment.strategy':'range'}
  c=Consumer(cfg); locally_paused=False
  def assign(client,parts):
   nonlocal locally_paused
   for part in parts: part.offset=0
   client.assign(parts)
   if parts:client.pause(parts)
   locally_paused=bool(parts);assign_readout(name,parts)
  def assign_readout(name,parts):
   with lock:observed[name]=[p.partition for p in parts]
  def revoke(_,parts):
   with lock:observed.pop(name,None)
  try:
   c.subscribe([t],on_assign=assign,on_revoke=revoke)
   while not stop.is_set():
    if ready.is_set() and locally_paused:
     current=c.assignment()
     c.resume(current);locally_paused=False
    msg=c.poll(.08)
    if ready.is_set() and msg and not msg.error():
     time.sleep(.09)
     with lock:counts[name]+=1
  finally:c.close()
 threads=[threading.Thread(target=stable_worker,args=(f'W{i+1}',)) for i in range(3)]
 for worker in threads:worker.start()
 try:
  deadline=time.monotonic()+22
  while time.monotonic()<deadline:
   with lock:layout=dict(observed)
   if len(layout)==3 and sorted(p for xs in layout.values() for p in xs)==list(range(n)):break
   time.sleep(.1)
  else:raise RuntimeError(f'Expected assignment did not become stable: {layout}')
  note('MEMBER ASSIGNMENTS',f'{n} partitions: {layout}')
  ready.set()
  time.sleep(1.25)
  with lock:done=sum(counts.values())
  note('COMPLETED IN FIXED WINDOW',f'{n} partitions: {done} completions in 1.25 s out of the same 18 records')
  return len([x for x in layout.values() if x]),done
 finally:
  stop.set()
  for worker in threads:worker.join()

if __name__=='__main__':
 a=fixture(1);b=fixture(3)
 assert a[0]==1 and b[0]==3 and 0<a[1]<b[1]<=18,(a,b)
 note('PASS','extra assignments increased the measured rate in this fixture only')
