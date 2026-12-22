#!/usr/bin/env python3
"""Build plots only from observed metrics."""
import json
import statistics
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path(sys.argv[1])
rows = json.loads((root / 'metrics.json').read_text())
ops = json.loads((root / 'operations.json').read_text())
out = root / 'plots'
out.mkdir(exist_ok=True)
rows = [r for r in rows if 'success' in r]
sweep = [r for r in rows if r['scenario']==11]
if (root/'raw').exists():
    complete={(r['series'],r['repeat'],r['delay_ms']) for r in rows}
    ops=[o for o in ops if (o['series'],o['repeat'],o['delay_ms']) in complete]
plt.rcParams.update({'figure.figsize':(9,5), 'font.size':11, 'axes.spines.top':False,
                     'axes.spines.right':False, 'axes.grid':True, 'grid.alpha':.18,
                     'axes.axisbelow':True})


def plot(name,title,x,y):
    plt.title(title,loc='left',pad=16,fontweight='bold')
    plt.xlabel(x)
    plt.ylabel(y)
    plt.ylim(bottom=0)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out/(name+'.png'),dpi=160)
    plt.close()


def bars(data,group,metric,label,scale=1):
    keys=sorted({r[group] for r in data if r.get(metric) is not None})
    values=[scale*statistics.mean(r[metric] for r in data if r[group]==key and r.get(metric) is not None)
            for key in keys]
    plt.bar(list(map(str,keys)),values,label=label,color='#167a80',width=.6)


if not sweep:
    for key, label in [('election_ms','Появление лидера'), ('ready_ms','Успешный PUT')]:
        plt.plot([r['repeat'] for r in rows], [r[key] for r in rows], 'o-', label=label)
    plot('failover','Аварийная остановка лидера','Номер повтора','Время от команды kill, мс')
    print(out)
    sys.exit(0)

bars([r for r in sweep if not r['delay_ms']],'min_ms','election_ms','Среднее успешных выборов без задержки')
plot('elections','Время до появления нового лидера','Нижняя граница таймаута, мс (верхняя вдвое больше)','Время, мс')
for metric,scale,name,title,y in [
        ('available',100,'delay','Запись после отказа лидера','Успешные пробы, %'),
        ('changes',1,'changes','Смена пары (терм, лидер) за окно наблюдения','Среднее число смен')]:
    for low,rpc in sorted({(r['min_ms'],r['rpc_ms']) for r in sweep}):
        data=[r for r in sweep if r['min_ms']==low and r['rpc_ms']==rpc]
        xs=sorted({r['delay_ms'] for r in data})
        ys=[scale*statistics.mean(r[metric] for r in data if r['delay_ms']==x) for x in xs]
        plt.plot(xs,ys,'o-',label=f'{low}–{low*2}, RPC {rpc} мс')
    plot(name,title,'Добавленная задержка запроса RPC, мс',y)

writes=[o['latency_ms'] for o in ops if o['method']=='PUT' and o['http']==200]
plt.scatter(range(1,len(writes)+1),writes,label='PUT · HTTP 200',color='#167a80')
plot('writes','Задержка подтверждённых записей','Номер успешной записи','Задержка, мс')
bars([r for r in rows if r['scenario'] in (3,4,5,6,7,9)],'scenario','ready_ms','До первого успешного PUT')
plot('recovery','Восстановление клиентских операций','Номер сценария (7 и 9 от запуска узлов)','Среднее время, мс')
bars([r for r in rows if r['scenario'] in (3,4,5,6,7)],'failed_nodes','available','Успех контрольной записи',100)
plot('availability','Работа кластера при отказах','Недоступные узлы из пяти','Успешные пробы, %')
print(out)
