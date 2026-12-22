"""Merge isolated projects and retain incomplete observations in the audit trail."""
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path
from experiments import dump

root = Path('experiments/final')
fields = ('scenario','min_ms','rpc_ms','delay_ms')


def collect(name):
    result=[]
    for path in sorted(root.glob('raw/*/'+name+'.json')):
        data=json.loads(path.read_text())
        with path.with_suffix('.csv').open() as file:
            table=list(csv.DictReader(file))
        assert len(table)==len(data)
        for row,record in zip(data,table):
            assert all(record[k]==('' if v is None else str(v)) for k,v in row.items())
            result.append(dict(series=path.parent.name,**row))
    dump(root,name,result)
    return result


def identity(row):
    return tuple(row[k] for k in (*fields,'series','repeat'))


def stats(row,name,values):
    row[name+'_n']=len(values)
    if values:
        for f in (min,statistics.mean,statistics.median,max):
            row[name+'_'+f.__name__]=round(f(values),2)


metrics=collect('metrics')
operations=collect('operations')
groups=defaultdict(list)
for r in metrics:
    groups[tuple(r[k] for k in fields)].append(r)
summary=[]
for key,rows in sorted(groups.items()):
    valid=[r for r in rows if 'success' in r]
    ids={identity(r) for r in valid}
    ops=[o for o in operations if identity(o) in ids]
    row=dict(zip(fields,key),completed=len(valid),incomplete=len(rows)-len(valid))
    assert len(ids)==len(valid)
    assert sum(o['http']==200 for o in ops)==sum(r['success'] for r in valid)
    for field in ('available','stable','changes','success','errors','timeouts','lost'):
        values=[r[field] for r in valid if field in r]
        if values:
            row[field]=sum(values)
    for field in ('initial_ms','election_ms','ready_ms','sync_ms'):
        stats(row,field,[r[field] for r in valid if r.get(field) is not None])
    for method in ('PUT','GET','DELETE'):
        stats(row,method,[o['latency_ms'] for o in ops if o['method']==method and o['http']==200])
    summary.append(row)
dump(root,'summary',summary)
print('completed',sum(r['completed'] for r in summary),'of',len(metrics),'operations',len(operations))
