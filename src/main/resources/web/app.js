const $ = id => document.getElementById(id);
const ids = [1,2,3,4,5].map(i => 'node-' + i);
const url = id => 'http://' + location.hostname + ':808' + id.split('-')[1];
const stamp = () => new Date().toLocaleTimeString('ru-RU');
let leaders = [];
const previous = {};
function eventLine(text) {
  const li = document.createElement('li');
  const time = document.createElement('time');
  time.textContent = stamp();
  li.append(time, text);
  $('events').prepend(li);
  if ($('events').children.length > 100) $('events').lastChild.remove();
}
for (const id of ids) {
  $('target').add(new Option(id,id));
  const card = document.createElement('article');
  card.id = id;
  card.innerHTML = '<div class="row"><strong>'+id+'</strong><div class="badge"></div></div>'+
    ['Терм','Лидер','Ключей','lastLogIndex','commitIndex','lastApplied'].map(label =>
      '<div class="row"><span>'+label+'</span><b>—</b></div>').join('')+
    '<progress></progress><p>Локальные данные · без гарантий</p><pre>—</pre>';
  $('nodes').append(card);
}
async function sample(id) {
  try {
    const [s,kv] = await Promise.all(['/status','/debug/state'].map(async path => {
      const r = await fetch(url(id)+path,{signal:AbortSignal.timeout(700)});
      if (!r.ok) throw Error(r.status);
      return r.json();
    }));
    return {...s,kv};
  } catch { return null; }
}
async function poll() {
  const all = await Promise.all(ids.map(sample));
  const online = all.filter(Boolean);
  const max = Math.max(1,...online.map(s=>s.lastLogIndex));
  leaders = online.filter(s=>s.role==='LEADER').sort((a,b)=>b.currentTerm-a.currentTerm);
  $('online').textContent = online.length+' / '+ids.length;
  $('quorum').textContent = online[0]?.quorum ?? '—';
  $('term').textContent = online.length ? Math.max(...online.map(s=>s.currentTerm)) : '—';
  $('clock').textContent = '●  Обновлено '+stamp();
  $('summary').textContent = leaders.length>1 ? 'Несколько локальных лидеров · возможное разделение сети' :
    !online.length ? 'Нет связи с узлами' : !leaders.length ? 'Лидер не наблюдается' :
    'Лидер по наблюдениям: '+leaders[0].nodeId+' · кворум требует проверки';
  all.forEach((s,i)=>{
    const id = ids[i], card = $(id), role = s?.role ?? 'OFFLINE';
    const change = role + (s ? ' · терм '+s.currentTerm : '');
    if (previous[id]!==change) eventLine(id+' → '+change);
    previous[id]=change;
    card.className=role;
    card.querySelector('.badge').textContent='● '+role;
    const values=s?[s.currentTerm,s.leaderId,Object.keys(s.kv).length,s.lastLogIndex,s.commitIndex,s.lastApplied]:[];
    card.querySelectorAll('b').forEach((v,n)=>v.textContent=values[n]??'—');
    const bar=card.querySelector('progress');
    bar.max=max;
    bar.value=s?.lastApplied??0;
    card.querySelector('pre').textContent=s?JSON.stringify(s.kv,null,2):'Нет связи';
  });
  setTimeout(poll,800);
}
$('method').onchange=()=> $('value').disabled=$('method').value!=='PUT';
document.querySelector('form').onsubmit=async e=>{
  e.preventDefault();
  const id=$('target').value||leaders[0]?.nodeId, method=$('method').value;
  if (!id) { $('result').textContent='Выберите конкретный узел'; return; }
  if (['.', '..'].includes($('key').value)) {
    $('result').textContent='Браузер нормализует этот путь. Используйте curl --path-as-is.';
    return;
  }
  const button=e.target.querySelector('button');
  button.disabled=true;
  $('result').textContent='Запрос к '+id+'…';
  try {
    const options={method,signal:AbortSignal.timeout(5000)};
    if(method==='PUT') {
      options.headers={'Content-Type':'application/json'};
      options.body=JSON.stringify({value:$('value').value});
    }
    const r=await fetch(url(id)+'/kv/'+encodeURIComponent($('key').value),options);
    $('result').textContent=id+' · HTTP '+r.status+'\n'+JSON.stringify(await r.json(),null,2);
    eventLine(id+' · '+method+' → HTTP '+r.status);
  } catch {
    $('result').textContent='Нет ответа · результат неизвестен';
    eventLine(id+' · '+method+' → нет ответа');
  } finally { button.disabled=false; }
};
poll();
