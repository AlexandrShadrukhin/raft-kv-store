# Видеодемонстрация за несколько минут

Работайте в одном Bash или zsh из корня проекта на стандартных портах. Откройте [панель](http://127.0.0.1:8080). Сценарий сохраняет тома и использует уникальный ключ.

## Запись и чтение

```bash
docker compose up -d --build
K="demo-$(date +%s)"
select_leader() {
  L=$(python3 -c 'from scripts.experiments import *; print(wait(leader,30))')
  U="http://127.0.0.1:808${L#node-}/kv/$K"
  echo "$L $U"
}
select_leader
curl -i -X PUT "$U" -H 'Content-Type: application/json' -d '{"value":"ИТМО"}'
curl -i "$U"
```

Покажите пять карточек и совпадение индексов. Повторите GET в форме с ключом из URL. При чтении журнал растёт на NO_OP.

## Авария и возврат

```bash
OLD=$L
docker compose kill "$OLD"
select_leader
curl -i "$U"
docker compose start "$OLD"
python3 -c 'from scripts.experiments import *; wait(synced,30)'
```

Покажите OFFLINE, новый терм, сохранённое значение и догнавший узел. При 409 повторите select_leader и GET.

## Потеря и восстановление большинства

```bash
select_leader
DOWN=$(python3 -c "from scripts.experiments import peers; print(' '.join(peers(['$L'])[:3]))")
echo "$DOWN" | xargs docker compose kill
curl -i --max-time 5 "$U"
docker compose up -d --no-build
python3 -c 'from scripts.experiments import *; wait(synced,30)'
select_leader
curl -i "$U"
curl -i -X DELETE "$U"
curl -i "$U"
docker compose ps
```

В двойке может оставаться локальный LEADER. GET ждёт большинство и возвращает 504. После возврата покажите значение, успешное удаление и 404. Завершите графиками из [исследования](final-results.md).
