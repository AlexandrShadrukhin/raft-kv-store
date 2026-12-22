"""After study.py stops, re-open interrupted projects and verify acknowledged keys."""
import json
import os
import re
import subprocess
from pathlib import Path
from experiments import NODES, call, compose, dump, wait, synced

root=Path('experiments/final')
checks=[]
for path in sorted(root.glob('raw/*/metrics.json')):
    rows=json.loads(path.read_text())
    if not any('success' not in row for row in rows):
        continue
    project=path.parent.name.split('-')[-1]
    assert re.fullmatch('kvstudy[0-9]+',project)
    names=subprocess.check_output(['docker','volume','ls','-q'],text=True).splitlines()
    assert all(f'{project}_data-{i}' in names for i in range(1,6))
    os.environ.update(COMPOSE_PROJECT_NAME=project,PORT_PREFIX='824')
    assert not subprocess.check_output(['docker','compose','ps','-aq'],text=True).strip()
    expected={}
    operations=path.with_name('operations.json')
    for op in json.loads(operations.read_text()) if operations.exists() else []:
        if op['http']==200 and op['method'] in ('PUT','DELETE'):
            expected[op['key']]=op['value']
    try:
        compose('up','-d','--no-build',*NODES,faults=False)
        wait(synced,60)
        code,state=call(NODES[0],'/debug/state',timeout=5)
        assert code==200
        missing=[k for k,v in expected.items() if state.get(k)!=v]
        checks.append(dict(series=path.parent.name,checked=len(expected),lost=len(missing)))
        dump(root,'recheck',checks)
        print(checks[-1],flush=True)
        assert not missing,missing
    finally:
        compose('down')
