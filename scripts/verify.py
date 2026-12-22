#!/usr/bin/env python3
"""Live checks with fault injection disabled. Run on the standard Compose stack."""
from concurrent.futures import ThreadPoolExecutor
import json
from urllib.parse import quote
from time import time_ns, monotonic
from experiments import NODES, call, compose, leader, peers, require, status, synced, wait
from urllib.request import urlopen, Request

# A single matching snapshot during JVM startup can precede another election.
last=None
since=0
def settled():
    global last,since
    n=leader()
    s=status(n) if n else {}
    current=(n,s.get('currentTerm'))
    if current!=last or s.get('role')!='LEADER':
        last,since=current,monotonic()
    if monotonic()-since>=1 and synced():
        return n


n=wait(settled,30)
key='verify-'+str(time_ns())
with urlopen('http://127.0.0.1:8080/',timeout=3) as page:
    require('Состояние кластера' in page.read().decode(),'dashboard')
for file in ('app.js','style.css'):
    with urlopen('http://127.0.0.1:8080/'+file,timeout=3) as page:
        require(page.status==200 and page.read(),file)
origin='http://127.0.0.1:8080'
req=Request('http://127.0.0.1:808'+n[-1]+'/kv/'+key,method='OPTIONS',
            headers={'Origin':origin,'Access-Control-Request-Method':'PUT'})
with urlopen(req,timeout=3) as r:
    require(r.headers.get('Access-Control-Allow-Origin')==origin,'CORS')
require(call(n,'/faults','POST',{'blocked':[],'delayMs':0,'loss':0})[0]!=200,'faults enabled')
follower=peers([n])[0]
code, result=call(follower,'/kv/'+key)
require(code==409 and result['leaderId']==n, (code,result))
require(call(n,'/kv/'+key,'PUT',{'value':123})[0]==400,'value type')


# Exercise the same origin, methods and encoded key as the dashboard form.
special=key+' /?#%+ 🔑'
url='http://127.0.0.1:808'+n[-1]+'/kv/'+quote(special,safe='')
for method in ('PUT','GET','DELETE'):
    data=json.dumps({'value':'мир'}).encode() if method=='PUT' else None
    request=Request(url,data,{'Origin':origin,'Content-Type':'application/json'},method=method)
    with urlopen(request,timeout=4) as response:
        require(response.headers.get('Access-Control-Allow-Origin')==origin,method)
        body=json.load(response)
        require(body['key']==special,body)
        require(body['value']=='мир' if method=='GET' else body['applied'],body)


def write(i):
    code, body=call(n,'/kv/'+key+'-'+str(i),'PUT',{'value':str(i)},4)
    require(code==200 and body.get('applied'),(code,body))


with ThreadPoolExecutor(8) as pool:
    list(pool.map(write,range(16)))
wait(synced)
for operation in ('restart','recreate'):
    if operation=='restart':
        compose('restart',follower,faults=False)
    else:
        compose('up','-d','--no-build','--force-recreate',follower,faults=False)
    wait(synced,30)
    state=call(follower,'/debug/state')[1]
    for i in range(16):
        require(state[key+'-'+str(i)]==str(i),i)
    print(operation,follower,status(follower)['lastApplied'],'16 values verified',flush=True)

n=wait(leader)
for i in range(16):
    path='/kv/'+key+'-'+str(i)
    require(call(n,path,timeout=4)[1].get('value')==str(i),i)
    require(call(n,path,'DELETE',timeout=4)[0]==200,i)
wait(synced)
print('Dashboard assets, CORS, leader hint, validation, concurrent writes and recovery OK')
