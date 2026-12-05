# SIS #4 — масштабирование и устойчивость каталога

Продолжение предметной области каталога из SIS #2 и PostgreSQL-опыта SIS #3. Это отдельный HTTP-сервис для трёх путей: карточка товара, список/поиск и асинхронное обновление остатка. Остальные RPC SIS #2 сюда не перенесены. Данные всех API-реплик хранятся в одной PostgreSQL; Redis ускоряет чтение карточки, Kafka отделяет прием команды от ее исполнения.

## Состав и поток запросов

```mermaid
flowchart LR
  C[Клиент] --> A[API: 2-5 реплик]
  A -->|cache-aside, TTL 5 с| R[(Redis)]
  A -->|cache miss, поиск| P[(PostgreSQL)]
  A -->|POST stock, 202| K[(Kafka: 3 partitions)]
  K --> W[2 worker-реплики]
  W -->|транзакция и дедупликация| P
  W -->|DEL product:id| R
```

`GET /api/v1/products/1` сначала проверяет Redis; при промахе или ошибке Redis читает PostgreSQL и записывает результат в кэш на 5 секунд. Поиск идет в PostgreSQL. `POST /api/v1/products/1/stock` проверяет существование товара и публикует команду в Kafka. Ответ `202` означает **принято в очередь**, а не выполнено. Worker обновляет остаток и сохраняет `request_id` в одной транзакции; повторная доставка не обновит остаток второй раз. После commit worker удаляет карточку из кэша. Если удаление не удалось, старая карточка может оставаться до истечения TTL.

## Быстрый запуск с Docker Compose

Нужен работающий Docker Engine и Docker Compose. Из папки `sis4`:

```bash
docker compose up --build -d
docker compose ps
curl http://127.0.0.1:8088/readyz
curl http://127.0.0.1:8088/api/v1/products/1
curl 'http://127.0.0.1:8088/api/v1/products?q=Product%2005'
curl -i -X POST http://127.0.0.1:8088/api/v1/products/1/stock \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"demo-stock-1","stock":7}'
curl http://127.0.0.1:8088/api/v1/products/1
```

Compose поднимает PostgreSQL, Redis, один Kafka broker, создает тему с тремя partition, API и worker. При первом старте SQL создает 100 000 тестовых товаров. Для повторной отправки используйте тот же `request_id` и то же тело. Первая команда может отобразиться в `GET` с небольшой задержкой; кэш ограничивает устаревание пятью секундами.

## Kubernetes с HPA

Нужны рабочий кластер, StorageClass, `metrics-server`, доступ к образам и Docker для сборки. `k8s/demo-dependencies.yaml` разворачивает однокопийные **учебные** PostgreSQL, Redis и Kafka; `k8s/catalog.yaml` разворачивает API, worker, Service и HPA. Команды из `sis4`:

```bash
docker build -t catalog-sis4:local .
# Для kind: kind load docker-image catalog-sis4:local
# В другом кластере отправьте образ в registry и замените image в k8s/catalog.yaml.
kubectl create secret generic catalog-db \
  --from-literal=password=catalog \
  --from-literal='url=postgres://catalog:catalog@postgres:5432/catalog?sslmode=disable'
kubectl create configmap catalog-init --from-file=001_init.sql=sql/001_init.sql
kubectl apply -f k8s/demo-dependencies.yaml
kubectl rollout status statefulset/postgres --timeout=180s
kubectl rollout status statefulset/broker --timeout=180s
kubectl wait --for=condition=complete job/catalog-topic --timeout=180s
kubectl apply -f k8s/catalog.yaml
kubectl rollout status deployment/catalog-api --timeout=180s
kubectl get pods,hpa
kubectl port-forward svc/catalog-api 8088:8080
```

В отдельном терминале можно запустить `go run ./cmd/loadtest -url http://127.0.0.1:8088 -workload get -n 30000 -c 128 -rate 10000 -keys 100`. HPA держит от 2 до 5 API-подов и целится в 60% CPU от `requests.cpu=100m`. CPU-метрика требует `metrics-server`; рост HPA не гарантирован коротким тестом или когда ограничение находится в БД. Worker остается в 2 репликах; трех partition достаточно для 2 одновременных consumer. Каждая API-реплика может открыть до 20 соединений PostgreSQL: при 5 репликах это максимум 100, плюс worker. База должна быть настроена на этот предел.

## Устойчивость и границы

- Ограничение 128 одновременных HTTP-запросов на реплику; избыток получает `503`. Для запросов, PostgreSQL, Redis и публикации в Kafka заданы тайм-ауты.
- Ошибка Redis не прерывает чтение: API идет в PostgreSQL. При недоступной БД `/readyz` отвечает `503`. При недоступной Kafka чтения продолжаются, а запись возвращает `503`.
- Worker повторяет временно неудачную транзакцию и фиксирует Kafka offset только после обработки. PostgreSQL-таблица `processed_stock_commands` делает обработку повторной доставки идемпотентной. Неизвестный товар или поврежденное сообщение отбрасываются с записью в лог; отдельной dead-letter очереди здесь нет.
- Demo-инфраструктура с одним broker и одним PostgreSQL **не обеспечивает высокую доступность**. Для production нужны отказоустойчивые Kafka и БД, TLS, настоящая аутентификация, секреты и мониторинг. POST не имеет аутентификации: это учебный стенд.
- SIS #4 реализует только перечисленные HTTP-пути. Поиск не использует Redis. `request_id` следует повторять только с тем же содержимым; API не проверяет конфликт разных тел с одним ID до публикации.

## Нагрузочные результаты и воспроизведение

Фактические локальные замеры и анализ находятся в [REPORT.md](REPORT.md). `cmd/loadtest` сохраняет p50/p95/p99, успешный RPS и ошибки в JSON. Для отдельного опыта без Docker в `scripts/local_verify.sh` и `scripts/target_verify.sh` указаны локальные порты PostgreSQL 55442, Redis 56379 и API 18088. Сырые результаты находятся в `results/`. Для запуска этих двух скриптов нужны уже запущенные PostgreSQL и Redis на этих портах; в обычном случае используйте Compose.
