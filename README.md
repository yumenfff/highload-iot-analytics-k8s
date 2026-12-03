# High-load IoT metrics service (Go, Redis, Kubernetes)

Сервис на Go принимает поток метрик от IoT-устройств, считает скользящее среднее и детектирует аномалии по z-score на чистом Go (без ML-библиотек), кэширует отчёты в Redis и разворачивается в Kubernetes с автомасштабированием по CPU. Мониторинг: Prometheus, Grafana, Alertmanager.

## Стек

Go 1.26, Redis 7, Docker, Kubernetes (Minikube), Helm, NGINX Ingress, Prometheus, Grafana, Alertmanager, Locust, Apache Bench.

## Архитектура

```
Locust / ab
    |
    v
NGINX Ingress ----> Service go-service ----> Pod go-service x2..5 (HPA, CPU 70%)
                                                |-- HTTP handlers (/ingest, /analyze, /healthz, /metrics)
                                                |-- channel --> goroutine Analyzer (rolling average, z-score)
                                                |-- channel --> goroutine Store (pipeline-запись в Redis)
                                                v
                                           Redis (кэш /analyze, последние метрики устройств)

Prometheus --scrape /metrics--> Grafana (3 дашборда) + Alertmanager (HighAnomalyRate)
```

## Эндпоинты

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/ingest` | приём метрики `{"device_id","timestamp","cpu","rps"}`, ответ 202 |
| GET | `/analyze` | отчёт аналитики, кэш в Redis (заголовок `X-Cache`: HIT, MISS, BYPASS), `?nocache=1` обходит кэш |
| GET | `/healthz` | состояние сервиса и Redis |
| GET | `/metrics` | метрики Prometheus |

pprof доступен на порту 6060.

## Аналитика

- **Сглаживание:** скользящее среднее по окну 50 событий на каждое устройство, оно же служит прогнозом.
- **Аномалии:** `|z| > 2`, где z = (x − mean) / σ по тому же окну.
- **Конкурентность:** запросы кладут события в канал без блокировки, обработку выполняет отдельная горутина; запись в Redis идёт пакетами через pipeline.

## Конфигурация (переменные окружения)

| Переменная | По умолчанию | Описание |
|---|---|---|
| `PORT` | 8080 | порт HTTP |
| `PPROF_ADDR` | :6060 | адрес pprof |
| `REDIS_ADDR` | localhost:6379 | адрес Redis |
| `WINDOW_SIZE` | 50 | размер окна |
| `Z_THRESHOLD` | 2 | порог аномалии в σ |
| `QUEUE_SIZE` | 10000 | размер очереди анализатора |
| `CACHE_TTL_MS` | 1000 | TTL кэша `/analyze` |

## Структура проекта

```
main.go, server.go, analytics.go, store.go, metrics.go   исходный код
analytics_test.go, server_test.go                        тесты и бенчмарк
Dockerfile, docker-compose.yml                           контейнеризация
k8s/                                                     манифесты Kubernetes и values для Helm
loadtest/                                                сценарий Locust и payload для ab
results/                                                 результаты нагрузочных тестов
```

## Локальный запуск

```bash
go mod tidy
go test -v -race ./...
go test -bench=. -benchmem -run='^$'
docker compose up --build -d
curl -s localhost:8080/healthz
```

## Развёртывание в Minikube

```bash
minikube start --driver=docker --cpus=4 --memory=4g
minikube addons enable ingress
minikube addons enable metrics-server

docker build -t go-service:local .
minikube image load go-service:local

kubectl apply -f k8s/namespace.yaml
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install redis bitnami/redis -n highload -f k8s/redis-values.yaml
kubectl apply -f k8s/configmap.yaml -f k8s/deployment.yaml -f k8s/service.yaml -f k8s/ingress.yaml -f k8s/hpa.yaml
```

Redis ставится Helm-чартом bitnami/redis с подменой образа на официальный `redis:7-alpine` (бесплатный каталог Bitnami ограничен), пробы чарта отключены.

## Мониторинг

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana https://grafana.github.io/helm-charts
kubectl create namespace monitoring
helm install prometheus prometheus-community/prometheus -n monitoring -f k8s/prometheus-values.yaml
kubectl apply -f k8s/dashboards.yaml
helm install grafana grafana/grafana -n monitoring -f k8s/grafana-values.yaml
```

Доступ:

```bash
minikube tunnel
kubectl port-forward -n monitoring svc/grafana 3000:80
kubectl port-forward -n monitoring svc/prometheus-server 9090:80
kubectl port-forward -n monitoring svc/prometheus-alertmanager 9093:9093
```

Grafana: http://localhost:3000, логин `admin`, пароль `admin`. Дашборды: «1. Load: RPS and replicas», «2. Latency», «3. Anomalies and analytics». Оповещение `HighAnomalyRate` срабатывает при более 5 аномалий в минуту.

## Нагрузочное тестирование

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install locust
locust -f loadtest/locustfile.py --host http://localhost --headless -u 250 -r 25 -t 8m --csv results/locust_k8s
```

## Результаты

| Показатель | Значение |
|---|---|
| Ложные срабатывания (синтетика) | 1,46% |
| Точность прогноза (синтетика) | 95,28% |
| Обработка одного события | 177,6 нс, 0 аллокаций |
| Размер образа | 22 МБ |
| `ab` на `/ingest` (Docker) | 34 270 RPS, 0 ошибок |
| Locust (Docker, 1 мин) | 1208,9 RPS, 0 ошибок |
| Locust (Kubernetes, 8 мин) | 1218 RPS, 584 524 запроса, 0,06% ошибок |
| Latency в Kubernetes | p50 9 мс, p95 44 мс, p99 91 мс |
| Автомасштабирование | 2 → 4 → 5 → 4 → 2 реплики |
| Кэш `/analyze` | 3,058 → 2,238 мс (−26,8%), 16 348 → 22 345 RPS |
| Hit-rate Redis | 97,7% |

## Оптимизация

- Кэш отчёта `/analyze` в Redis с TTL 1 с.
- Redis: `maxmemory 128mb`, политика `allkeys-lru`, вытеснений 0.
- `requests.cpu` 100m → 70m: HPA стал срабатывать вовремя.
- pprof под нагрузкой: основное время уходит на сетевой и HTTP-стек, аналитика занимает около 1% CPU.