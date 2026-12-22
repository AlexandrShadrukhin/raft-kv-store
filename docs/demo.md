# Демонстрация

Команды выполняются в корне репозитория в Bash или zsh. Держите рядом [панель](http://127.0.0.1:8080/) и второй терминал с `docker compose logs -f --tail 8`. Используйте отдельный демонстрационный кластер.

## 1. Запуск и запись

```bash
docker compose up -d --build
docker compose ps
find_raft_leader() {
  L=$(python3 -c 'from scripts.experiments import wait,leader; print(wait(leader))')
  URL="http://127.0.0.1:808${L#node-}"
  echo "$L $URL"
}
find_raft_leader
curl -i -X PUT "$URL/kv/course-demo" -H 'Content-Type: application/json' -d '{"value":"ИТМО"}'
curl -i "$URL/kv/course-demo"
```

Покажите рост индексов, включая барьер чтения. Дождитесь одинакового lastApplied. Карточки отражают локальные данные. В форме можно выбрать follower и увидеть 409.

## 2. Авария и заморозка

```bash
OLD=$L
docker compose kill "$OLD"
find_raft_leader
curl -i "$URL/kv/course-demo"
docker compose start "$OLD"
python3 -c 'from scripts.experiments import *; wait(synced,30)'
find_raft_leader
OLD=$L
docker compose pause "$OLD"
find_raft_leader
curl -i -X PUT "$URL/kv/course-demo" -H 'Content-Type: application/json' -d '{"value":"после выборов"}'
docker compose unpause "$OLD"
python3 -c 'from scripts.experiments import *; wait(synced,30)'
```

Обратите внимание на терм и возвращение прежнего лидера в FOLLOWER. Если запрос попал в переходный период, заново определите лидера и прочитайте итог.

## 3. Порог большинства

```bash
docker compose stop node-4 node-5
find_raft_leader
curl -i "$URL/kv/course-demo"
# Убираем ещё один follower, оставляя текущего лидера
F=node-3
if [ "$L" = node-3 ]; then F=node-2; fi
docker compose stop "$F"
curl -i "$URL/kv/course-demo"
curl -i -X PUT "$URL/kv/uncertain" -H 'Content-Type: application/json' -d '{"value":"возможно применится"}'
docker compose start "$F"
python3 -c 'from scripts.experiments import *; wait(lambda: all(sample(NODES[:3]).values()))'
find_raft_leader
curl -i "$URL/kv/course-demo"
docker compose start node-4 node-5
python3 -c 'from scripts.experiments import *; wait(synced,30)'
```

Две оставшиеся реплики не могут подтвердить новую команду. Роль LEADER может сохраняться. После возврата большинства проверьте также ключ uncertain и объясните неопределённый результат таймаута.

## 4. Разделение и перезапуск

Выполните [ручное разделение из методики](experiments.md#ручная-инъекция-сбоев). В панели выберите обоих лидеров по очереди и выполните PUT одного ключа с разными значениями. Снимите разделение и дождитесь одинаковых журналов. Верните обычный режим без инъекции.

```bash
docker compose kill node-1 node-2 node-3 node-4 node-5
docker compose start node-1 node-2 node-3 node-4 node-5
python3 -c 'from scripts.experiments import *; wait(synced,30)'
find_raft_leader
curl -i "$URL/kv/course-demo"
```

В завершение покажите реальные CSV и графики экспериментов. Остановить стенд с сохранением томов можно командой `docker compose down`.
