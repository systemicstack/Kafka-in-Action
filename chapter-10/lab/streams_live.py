"""Live Kafka Streams topology, not TopologyTestDriver."""
from pathlib import Path
import sys,time,uuid
from confluent_kafka import Consumer,TopicPartition
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'workbench/streams'))
from live_tools import make_topics,worker,send,read,client,server
tag='m10-'+uuid.uuid4().hex[:7]+'-'
raw,products,review,accepted,ref=[tag+s for s in ('raw-orders','products','review-orders','accepted-orders','reference-ready')]
make_topics(raw,products,review,accepted,ref)
with worker('routes',tag):
    send([(products,'P8','Notebook',None)])
    ref_state=read(ref,1)
    assert ref_state==[('P8','Notebook')],ref_state
    print(f'REFERENCE READY | {ref_state}')
    send([(raw,'A104','ACCEPT,P8,private-metadata',None),(raw,'B205','REVIEW,P8,private-metadata',None),
          (raw,'C306','ACCEPT,P9,private-metadata',None),(raw,'INVALID','bad',None)])
    print('INPUT ORDERS | A104 accept, B205 review, C306 missing reference, INVALID malformed')
    a=read(accepted,2);b=read(review,1)
    assert a==[('P8','ACCEPT,P8,A104,Notebook'),('P9','ACCEPT,P9,C306,MISSING_REFERENCE')],a
    assert b==[('B205','REVIEW,P8,B205')],b
    repartitions=[t for t in client.list_topics(timeout=8).topics if t.startswith(tag) and 'by-product-repartition' in t]
    assert repartitions,repartitions
    print(f'REPARTITION TOPIC | {repartitions[0]}')
    for key,value in a: print(f'ACCEPTED | key={key} | {value}')
    print(f'REVIEW   | key={b[0][0]} | {b[0][1]}')
    if "--independent-reader" in sys.argv:
        def subscribe(label):
            c=Consumer({**server,"group.id":tag+label,"enable.auto.commit":False,"auto.offset.reset":"earliest"})
            c.subscribe([accepted])
            return c
        def two(c):
            records=[]; deadline=time.monotonic()+20
            while len(records)<2 and time.monotonic()<deadline:
                v=c.poll(.5)
                if v is not None and not v.error():records.append(v)
            assert len(records)==2
            return records
        def progress(c):return c.committed([TopicPartition(accepted,0)],timeout=8)[0].offset
        inventory=subscribe("inventory");reporting=subscribe("reporting")
        try:
            inv=two(inventory)
            inventory.commit(message=inv[-1],asynchronous=False)
            saved=progress(inventory)
            assert saved==2
            print(f"INVENTORY GROUP | derived offsets read: {[m.offset() for m in inv]} | saved next offset={saved}")
            rep=two(reporting)
            reporting.commit(message=rep[-1],asynchronous=False)
            assert [m.value() for m in inv]==[m.value() for m in rep] and progress(inventory)==saved and progress(reporting)==2
            print(f"REPORTING GROUP | same derived offsets read: {[m.offset() for m in rep]} | saved next offset={progress(reporting)}")
            print(f"INVENTORY RECHECK | saved next offset still {progress(inventory)} | no new raw input published")
        finally:
            inventory.close(); reporting.close()

print('PASS | verified routing and enrichment on a live Kafka broker')
