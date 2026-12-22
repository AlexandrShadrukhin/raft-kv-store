"""Run isolated series. Each Compose project owns fresh named volumes."""
import json
import os
import traceback
import sys
import time
from pathlib import Path
from experiments import Run, compose, wait, synced, NODES

# Independent lanes share the host but never ports, networks or files.
lanes = [
    [1,2,3,4,5,6,7,8,9,10],
    [(150,1500,[0,90,160]), (600,1500,[0,300,650])],
    [(300,1500,[0,150,300]), (1000,1500,[0,500,1050])],
    [(600,250,[150,300]), (600,1500,[150])]
]


def series(root, lane, index, spec, repeat):
    low,rpc,delays = spec if isinstance(spec,tuple) else (300,250,[])
    project=f'kvstudy{time.time_ns()}'
    os.environ.update(COMPOSE_PROJECT_NAME=project,PORT_PREFIX=str(820+lane),RPC_TIMEOUT_MS=str(rpc))
    directory=root/f'{lane}-{index}-{project}'
    directory.mkdir(parents=True)
    run=Run(directory,False)
    print(directory,flush=True)
    try:
        if spec!=1:
            compose('up','-d','--no-build',*NODES,low=low)
            wait(synced,30)
        for i in range(1,repeat+1):
            if delays:
                for delay in delays:
                    run.sweep(low,delay,i)
            elif spec==1:
                run.boot(i)
            elif spec==2:
                run.normal(i)
            elif spec==8:
                run.split(i)
            elif spec==10:
                run.load(i)
            else:
                run.failure(spec,i)
    except Exception:
        (directory/'failure.txt').write_text(traceback.format_exc().splitlines()[-1].split(' at 0x')[0]+'\n')
        raise
    finally:
        run.save()
        compose('unpause',*NODES,check=False)
        compose('down',low=low)


def complete(root,lane,index,spec):
    for attempt in range(5):
        rows=[row for path in root.glob(f'{lane}-{index}-*/metrics.json')
              for row in json.loads(path.read_text()) if 'success' in row]
        delays=spec[2] if isinstance(spec,tuple) else [0]
        missing={d:10-sum(r['delay_ms']==d for r in rows) for d in delays}
        todo=[d for d in delays if missing[d]>0]
        if not todo:
            return
        if attempt==4:
            break
        batch=(*spec[:2],todo) if isinstance(spec,tuple) else spec
        try:
            series(root,lane,index,batch,min(missing[d] for d in todo))
        except (AssertionError,TimeoutError,RuntimeError):
            traceback.print_exc()
    raise RuntimeError(f'Inspect incomplete series {lane}-{index}')


if __name__=='__main__':
    for lane in map(int,sys.argv[1:]):
        for index,spec in enumerate(lanes[lane]):
            complete(Path('experiments/final/raw'),lane,index,spec)
