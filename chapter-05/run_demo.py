#!/usr/bin/env python3
"""Run one progressive consumer lab. Every verification comes from the real broker."""
import os, re, shlex, subprocess as sp, time
from pathlib import Path

os.chdir(Path(__file__).resolve().parent)
CAPTURE=os.environ.get('KAFKA_M05_CAPTURE_DIR')
LOGS=Path(CAPTURE)/'workers' if CAPTURE else Path('../evidence/workers')
LOGS.mkdir(parents=True, exist_ok=True)
TOPIC = 'orders-m05-' + str(int(time.time()))
INV = 'inventory-' + TOPIC.rsplit('-', 1)[1]
REP = 'reporting-' + TOPIC.rsplit('-', 1)[1]
JAVA = ['java', '-cp', 'target/classes:target/dependency/*', 'Lab']
workers = {}
def say(*a):
    if CAPTURE:
        with (Path(CAPTURE)/'events.tsv').open('a') as f:
            text=' '.join(map(str,a))
            for line in text.splitlines():
                if line.strip(): f.write(f'{time.time():.6f}\t{line}\n')
    print(*a, flush=True)
    if CAPTURE and a and str(a[0]).startswith('$'):
        time.sleep(.33)
def lab(cmd, *a, echo=True, print_out=True):
    args = list(map(str, a))
    if echo: say('$ lab', shlex.join([cmd, TOPIC, *args]))
    result = sp.run(JAVA + [cmd, TOPIC, *args], check=True, text=True, capture_output=True, timeout=20).stdout.strip()
    if print_out: say(result)
    return result
def worker(name, mode='normal', delay=0, maxpoll=15000, group=INV):
    say(f'$ start {name}  group={group}  mode={mode}  delay={delay}ms  max.poll.interval.ms={maxpoll}')
    f = LOGS/f'{name}.txt'
    with f.open('w') as stream:
        proc = sp.Popen(JAVA+['consume', TOPIC, group, name, mode, str(delay), str(maxpoll)], stdout=stream, stderr=stream)
    workers[name]=(proc,f)
def stop(name):
    say('$ stop', name)
    p, _ = workers[name]
    if p.poll() is None:
        p.kill()
        p.wait(timeout=6)
def wait_for(fn, timeout=36):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        found=fn()
        if found: return found
        time.sleep(.6)
    raise RuntimeError('Timed out waiting for Kafka evidence')
def find(name, pattern, report=True):
    _, f=workers[name]
    v=wait_for(lambda:re.search(pattern,f.read_text(),re.M))
    if report: say(v.group())
    return v
def status_when(pred,group=INV):
    say('$ lab status',TOPIC,group)
    def once():
        try: out=lab('status',group,echo=False,print_out=False)
        except sp.CalledProcessError: return False
        return out if pred(out) else False
    s=wait_for(once)
    say(s)
    return s
def stable(s,n):
    return 'STATE Stable' in s and len(re.findall(r'^MEMBER ',s,re.M))==n
def drained(s, partition=None):
    rows=re.findall(r'^P(\d) .* LAG (\d+|[-—])',s,re.M)
    return len(rows)==3 and all(v=='0' for k,v in rows if partition is None or str(partition)==k)
def rnd(n):
    if CAPTURE:
        time.sleep(1.2)
        with (Path(CAPTURE)/'marks.tsv').open('a') as f:
            f.write(f'{n+1:02}\t{time.time():.6f}\n')
        print('\033[2J\033[H',end='',flush=True)
    say('=== ROUND '+str(n)+' ===')
try:
    rnd(1)
    lab('topic')
    lab('seed',8,0)
    worker('A',delay=750)
    find('A',r'^A COMMITTED P\d NEXT \d+')
    status_when(lambda s:stable(s,1) and bool(re.search(r'LAG [1-9]',s)))
    worker('B',delay=500)
    status_when(lambda s:stable(s,2))
    say('OBSERVED two members now share three partitions.')
    rnd(2)
    worker('C')
    status_when(lambda s:stable(s,3))
    worker('D')
    status_when(lambda s:stable(s,4) and 'MEMBER D  []' in s)
    stop('D')
    stop('C')
    status_when(lambda s:stable(s,2) and drained(s))
    say('OBSERVED the fourth member had no partition.')
    rnd(3)
    stop('A')
    status_when(lambda s:stable(s,1) and 'MEMBER B  [P0, P1, P2]' in s)
    say('OBSERVED B took over all three partitions after A stopped.')
    rnd(4)
    stop('B')
    worker('Pause','before-commit')
    status_when(lambda s:stable(s,1) and 'MEMBER Pause' in s)
    lab('seed',1,8,0)
    find('Pause',r'^Pause PAUSED BEFORE COMMIT P0 OFFSET 8 order-0-8')
    stop('Pause')
    worker('Resume')
    find('Resume',r'^Resume PROCESSED P0 OFFSET 8 order-0-8')
    find('Resume',r'^Resume COMMITTED P0 NEXT 9')
    say('OBSERVED partition 0 offset 8 was processed again.')
    rnd(5)
    stop('Resume')
    worker('Early','commit-first')
    status_when(lambda s:stable(s,1) and 'MEMBER Early' in s)
    lab('seed',1,9,0)
    find('Early',r'^Early COMMITTED 10 BEFORE PROCESSING P0 OFFSET 9 order-0-9')
    stop('Early')
    worker('Late')
    status_when(lambda s:stable(s,1) and 'MEMBER Late' in s and 'P0  COMMITTED 10  END 10  LAG 0' in s)
    lab('seed',1,10,0)
    find('Late',r'^Late PROCESSED P0 OFFSET 10 order-0-10')
    assert not re.search(r'PROCESSED P0 OFFSET 9 ',workers['Late'][1].read_text())
    say('OBSERVED the replacement starts at offset 10, so the early commit skipped unfinished offset 9.')
    rnd(6)
    stop('Late')
    worker('ASlow',delay=5500,maxpoll=3000)
    worker('BFast')
    status_when(lambda s:stable(s,2) and re.search(r'MEMBER ASlow +\[P0',s))
    lab('seed',1,11,0)
    find('ASlow',r'^ASlow COMMIT FAILED AFTER LEAVING GROUP')
    find('BFast',r'^BFast PROCESSED P0 OFFSET 11 order-0-11')
    stop('ASlow')
    worker('ABounded',delay=250,maxpoll=3000)
    status_when(lambda s:stable(s,2) and re.search(r'MEMBER ABounded +\[P0',s))
    lab('seed',1,12,0)
    find('ABounded',r'^ABounded COMMITTED P0 NEXT 13')
    say('OBSERVED shortening work per poll kept the commit healthy in this run.')
    rnd(7)
    worker('Reporting',group=REP)
    find('Reporting',r'^Reporting PROCESSED P0 OFFSET 0 order-0-0')
    status_when(lambda s:stable(s,1) and 'MEMBER Reporting' in s,REP)
    status_when(lambda s:stable(s,2) and 'P0  COMMITTED 13' in s)
    say('OBSERVED reporting can replay history while inventory retains its own position.')
    rnd(8)
    lab('seed',32,13,0)
    status_when(lambda s:stable(s,2) and bool(re.search(r'^P0 .* LAG [1-9]',s,re.M)))
    status_when(lambda s:stable(s,2) and drained(s))
    say('OBSERVED assignment stayed stable while the P0 backlog drained. Compare with poll-interval loss in round 6.')
    say('PASS — Eight rounds verified from the same topic and inventory group.')
finally:
    for name,(p,_) in workers.items():
        if p.poll() is None:
            p.kill()
            p.wait(timeout=6)
