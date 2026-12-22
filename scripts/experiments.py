#!/usr/bin/env python3
"""Five-node Compose experiments. Run from the project root."""
import argparse
import csv
import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

NODES = tuple(f'node-{i}' for i in range(1, 6))
now = time.monotonic
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def ms(start):
    return round(1000 * (now() - start), 2)


def compose(*args, low=300, faults=True, check=True):
    env = dict(os.environ, ENABLE_FAULTS=str(faults).lower(), HEARTBEAT_MS='100',
               ELECTION_MIN_MS=str(low), ELECTION_MAX_MS=str(low*2),
               CLIENT_TIMEOUT_MS='1800', RPC_TIMEOUT_MS=os.getenv('RPC_TIMEOUT_MS','250'))
    result = subprocess.run(['docker', 'compose', *args], env=env, capture_output=True,
                            text=True, timeout=90)
    if check and result.returncode:
        raise RuntimeError(result.stderr)
    return result.returncode


def call(node, path, method='GET', body=None, timeout=.45):
    url = 'http://127.0.0.1:' + os.getenv('PORT_PREFIX','808') + node[-1] + path
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data, {'Content-Type': 'application/json'}, method=method)
    try:
        with http.open(req, timeout=timeout) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        with e:
            return e.code, json.load(e)
    except (OSError, ValueError, TimeoutError, ConnectionError):
        return 0, {}


def wait(test, timeout=15):
    end = now() + timeout
    while now() < end:
        value = test()
        if value:
            return value
        time.sleep(.05)
    raise TimeoutError(test)


def require(value, message):
    if not value:
        raise AssertionError(message)
    return value


def status(node):
    code, value = call(node, '/status')
    return value if code == 200 else {}


def sample(nodes=NODES):
    with ThreadPoolExecutor(5) as pool:
        return dict(zip(nodes, pool.map(status, nodes)))


def leader(nodes=NODES):
    candidates = [(s['currentTerm'], n) for n, s in sample(nodes).items()
                  if s.get('role') == 'LEADER']
    return max(candidates)[1] if candidates else None


def peers(excluded):
    return [n for n in NODES if n not in excluded]


def inject(side=(), delay=0, loss=0):
    for n in NODES:
        blocked = [p for p in NODES if (p in side) != (n in side)]
        code, _ = call(n, '/faults', 'POST', dict(blocked=blocked, delayMs=delay, loss=loss), 2)
        require(code == 200, f'fault injection {n}: {code}')


def synced():
    statuses = list(sample().values())
    if not all(statuses) or sum(s['role']=='LEADER' for s in statuses) != 1:
        return False
    last = statuses[0]['lastLogIndex']
    if not all(s['lastApplied'] == s['commitIndex'] == s['lastLogIndex'] == last for s in statuses):
        return False
    for path in ('/debug/state', '/debug/log'):
        values = [call(n, path, timeout=3) for n in NODES]
        if values[0][0]!=200 or any(v != values[0] for v in values):
            return False
    return True


def dump(directory, name, rows):
    if not rows:
        return
    (directory / (name+'.json')).write_text(json.dumps(rows, ensure_ascii=False, indent=2))
    with (directory / (name+'.csv')).open('w', newline='') as f:
        w = csv.DictWriter(f, lineterminator='\n', fieldnames=list(dict.fromkeys(k for row in rows for k in row)))
        w.writeheader()
        w.writerows(rows)


class Run:
    def __init__(self, directory, quick):
        self.directory = directory
        self.quick = quick
        self.rows = []
        self.ops = []
        self.expected = {}
        self.prefix = directory.name + '-' + str(time.time_ns()) + '-'
        self.start = now()

    def begin(self, scenario, repeat, low=300, delay=0, failed=0):
        self.row = dict(scenario=scenario, repeat=repeat, heartbeat_ms=100, min_ms=low, max_ms=2*low,
                        delay_ms=delay, failed_nodes=failed, rpc_ms=int(os.getenv("RPC_TIMEOUT_MS","250")), client_ms=1800)
        self.rows.append(self.row)
        self.offset = len(self.ops)

    def finish(self):
        ops = self.ops[self.offset:]
        self.row.update(success=sum(o['http']==200 for o in ops),
                        errors=sum(o['http'] not in (200,504,0,o['expected']) for o in ops),
                        timeouts=sum(o['http'] in (504,0) for o in ops))
        print(self.row, flush=True)
        self.save()

    def save(self):
        dump(self.directory,'metrics',self.rows)
        dump(self.directory,'operations',self.ops)

    def kv(self, n, method, key, value=None, expected=200):
        start = now()
        code, result = call(n, '/kv/'+urllib.parse.quote(self.prefix+key, safe=''), method,
                            {'value':value} if method=='PUT' else None, 4)
        self.ops.append(dict(**{k:self.row[k] for k in ('scenario','repeat','min_ms','delay_ms','rpc_ms')},
                             start_ms=round((start-self.start)*1000,2), node=n, method=method,
                             key=self.prefix+key, value=value, expected=expected, http=code, latency_ms=ms(start)))
        if code == 200:
            if method=='PUT':
                self.expected[key]=value
            if method=='DELETE':
                self.expected.pop(key,None)
        if expected is not None:
            require(code==expected, (method, n, key, code, result))
            if method=='GET' and expected==200:
                require(result.get('value')==self.expected[key], (key,result))
        return code

    def check(self):
        wait(synced,25)
        state = call(NODES[0],'/debug/state',timeout=3)[1]
        missing = [k for k,v in self.expected.items() if state.get(self.prefix+k)!=v]
        self.row.update(checked=len(self.expected), lost=len(missing))
        require(not missing, missing)

    def boot(self, repeat):
        self.begin(1,repeat)
        compose('stop',*NODES)
        start=now()
        compose('up','-d','--no-build')
        wait(leader)
        self.row['initial_ms']=ms(start)
        self.row['ready_ms']=self.ready(start)
        self.check()
        self.watch(.7 if self.quick else 2)
        self.finish()

    def ready(self,start,nodes=NODES):
        def probe():
            n=leader(nodes)
            if n and self.kv(n,'PUT','probe','ok',None)==200:
                return ms(start)
        return wait(probe,20)

    def watch(self,duration,nodes=NODES):
        end=now()+duration
        last=None
        changes=0
        empty=0
        terms=[]
        while now()<end:
            view=sample(nodes)
            terms.extend(s['currentTerm'] for s in view.values() if s)
            candidates=[(s['currentTerm'],n) for n,s in view.items() if s.get('role')=='LEADER']
            if candidates:
                current=max(candidates)
                changes+=int(last is not None and last!=current)
                last=current
            else:
                empty+=1
            time.sleep(.1)
        self.row.update(changes=changes,no_leader_samples=empty,term_span=max(terms)-min(terms) if terms else None)

    def normal(self,repeat=1):
        self.begin(2,repeat)
        n=wait(leader)
        for key in ('город / + #?','second','third'):
            self.kv(n,'PUT',key,'Санкт-Петербург 🔑')
            self.kv(n,'GET',key)
        self.kv(n,'PUT','second','changed')
        self.kv(n,'GET','second')
        self.kv(n,'DELETE','third')
        self.kv(n,'GET','third',expected=404)
        self.check()
        require(self.prefix+'third' not in call(n,'/debug/state')[1], 'delete not replicated')
        self.finish()

    def failure(self,scenario,repeat):
        wait(synced)
        old=wait(leader)
        down={3:[peers([old])[0]],4:[old],5:[old],6:[old,peers([old])[0]],
              7:peers([old])[:3],9:list(NODES)}[scenario]
        live=peers(down)
        self.begin(scenario,repeat,failed=len(down))
        self.row.update(old=old, log_start=status(old)['lastLogIndex'])
        self.kv(old,'PUT','anchor',str(repeat))
        if scenario==4:
            self.kv(old,'PUT','failover-'+str(repeat),str(repeat))
        action={3:'stop',5:'pause'}.get(scenario,'kill')
        start=now()
        compose(action,*down)
        if scenario==7:
            self.kv(old,'PUT','unknown','uncertain',504)
            self.kv(old,'GET','anchor',expected=504)
            self.row['available']=0
            third=down.pop()
            live.append(third)
            start=now()
            compose('start',third)
        if scenario==9:
            require(not any(sample().values()), 'expected all nodes offline')
            start=now()
            compose('start',*down)
            live=list(NODES)
        n=wait(lambda:leader(live))
        if scenario in (4,5,6,9):
            self.row['election_ms']=ms(start)
        self.row['ready_ms']=self.ready(start,live)
        if scenario!=7:
            self.row['available']=1
        n=wait(lambda:leader(live))
        self.kv(n,'GET','anchor')
        if scenario==4:
            self.kv(n,'GET','failover-'+str(repeat))
        self.kv(n,'PUT',f'after{scenario}','continued')
        if scenario!=9:
            returned=now()
            compose('unpause' if scenario==5 else 'start',*down)
        self.check()
        self.row['sync_ms']=ms(start if scenario==9 else returned)
        self.finish()

    def split(self,repeat=1):
        self.begin(8,repeat)
        old=wait(leader)
        side=[old,peers([old])[0]]
        start=now()
        inject(side)
        new=wait(lambda:leader(peers(side)))
        self.row['election_ms']=ms(start)
        self.row.update(old=old,new=new,ready_ms=self.ready(start,peers(side)))
        self.kv(old,'PUT','conflict','minority',504)
        self.kv(new,'PUT','conflict','majority')
        require(status(old)['role']=='LEADER', 'old leader unexpectedly stepped down')
        self.kv(old,'GET','conflict',expected=504)
        restored=now()
        inject()
        self.check()
        self.row['sync_ms']=ms(restored)
        self.kv(wait(leader),'GET','conflict')
        self.finish()

    def load(self,repeat=1):
        self.begin(10,repeat,failed=1)
        n=wait(leader)
        done=threading.Event()
        def writer(worker):
            i=0
            while i<30 and (not done.is_set() or i<10):
                dest=leader()
                if dest:
                    self.kv(dest,'PUT',f'stream-{repeat}-{worker}-{i}',str(i),None)
                    i+=1
                time.sleep(.05)
        with ThreadPoolExecutor(3) as pool:
            work=[pool.submit(writer,j) for j in range(3)]
            try:
                wait(lambda: len(self.ops)>self.offset+2)
                start=now()
                compose('kill',n)
                wait(lambda:leader(peers([n])))
                self.row['election_ms']=ms(start)
                self.row['ready_ms']=self.ready(start,peers([n]))
                time.sleep(.6)
                compose('start',n)
                wait(lambda:status(n))
            finally:
                done.set()
            for future in work:
                future.result()
        self.check()
        self.finish()

    def sweep(self,low,delay,repeat):
        self.begin(11,repeat,low,delay,1)
        wait(synced,30)
        old=wait(leader)
        live=peers([old])
        self.row.update(old=old,log_start=status(old)['lastLogIndex'])
        inject(delay=delay)
        require(leader()==old,'leader changed during injection')
        start=now()
        compose('kill',old)
        try:
            wait(lambda:leader(live),max(2.5,low*.004))
            self.row['election_ms']=ms(start)
        except TimeoutError:
            self.row['election_ms']=None
        self.watch(2,live)
        dest=leader(live)
        self.row['available']=int(bool(dest and self.kv(dest,'PUT',f'sweep-{delay}-{repeat}','ok',None)==200))
        self.row['stable']=int(self.row['election_ms'] is not None and self.row['available']
                               and not self.row['changes'] and not self.row['no_leader_samples']
                               and not self.row['term_span'])
        compose('start',old)
        wait(lambda:status(old))
        restored=now()
        inject()
        self.row['ready_ms']=self.ready(restored)
        self.check()
        self.finish()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--mode',choices=['smoke','full','failover'],default='full')
    parser.add_argument('--repeats',type=int)
    parser.add_argument('--out',type=Path)
    args=parser.parse_args()
    quick=args.mode=='smoke'
    repeats=args.repeats or (1 if quick else 10)
    require(repeats>0,'positive repeats required')
    directory=args.out or Path('experiments')/(args.mode+'-'+time.strftime('%Y%m%d-%H%M%S'))
    directory.mkdir(parents=True,exist_ok=False)
    run=Run(directory,quick)
    print(directory,flush=True)
    try:
        if args.mode=='failover':
            compose('up','-d','--no-build',faults=False)
            for i in range(repeats):
                run.failure(4,i+1)
            return
        for i in range(repeats):
            run.boot(i+1)
            run.normal(i+1)
            for scenario in (3,4,5,6,7,9):
                run.failure(scenario,i+1)
            run.split(i+1)
            run.load(i+1)
        for low in (150,300,600,1000):
            compose('up','-d','--no-build',low=low)
            for delay in ([0,low] if quick else [0,75,int(low*.6),low,low*2]):
                for i in range(repeats):
                    run.sweep(low,delay,i+1)
    finally:
        run.save()
        compose('unpause',*NODES,check=False)
        compose('up','-d','--no-build',faults=False)
        wait(synced,30)


if __name__=='__main__':
    main()
