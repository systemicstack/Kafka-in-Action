"""Real broker window outputs under two grace settings, plus a restore check."""
from datetime import datetime,timezone
from pathlib import Path
import sys,uuid
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'workbench/streams'))
from live_tools import make_topics,worker,send,read,watermarks,client
def num(b):return int.from_bytes(b,'big',signed=True)
base=int(datetime(2026,1,1,10,0,tzinfo=timezone.utc).timestamp()*1000)
stamp=[('A104',0),('B205',300),('C306',330),('D407',299),('E508',361),('F609',298)]
for grace in (0,60):
    tag=f'm11-g{grace}-'+uuid.uuid4().hex[:5]+'-'
    raw,updates,final=[tag+s for s in ('orders-by-region','window-updates','window-final')]
    make_topics(raw,updates,final)
    with worker('windows',tag,grace):
        print(f'INPUT | grace={grace}s | relative event seconds={[i for _,i in stamp]}')
        send([(raw,'east',id,base+sec*1000) for id,sec in stamp])
        output=read(updates,4 if grace==0 else 5,num)
        done=read(final,1,num)
        assert output.count(('east@0',2))==int(grace==60),output
        assert done==[('east@0',2 if grace else 1)],done
        print(f'UPDATES | grace={grace}s | {output}')
        print(f'FINAL   | grace={grace}s | closed window={done[0][0]} count={done[0][1]}')
    if grace and '--verify-restore' in sys.argv:
        state_topics=[n for n in client.list_topics(timeout=10).topics if n.startswith(tag) and 'region-window-counts-changelog' in n]
        assert state_topics
        start=watermarks(updates)[1]
        with worker('windows',tag,grace):
            # Fresh local directory, same application ID, same Kafka group.
            send([(raw,'east','G710',base+362000)])
            restored=read(updates,1,num,start)
            assert restored==[('east@300',4)],restored
            print('RESTORE | fresh local state directory, same application ID')
            print(f'CHANGELOG | {state_topics[0]}')
            print(f'AFTER RESTART | {restored[0][0]} advanced from 3 to {restored[0][1]}')
print('PASS | live grace and final output verified' + (', including changelog-backed restart' if '--verify-restore' in sys.argv else ''))
