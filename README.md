# HighLoad Service с базовой аналитикой (rolling average + z-score)

Учебный проект по HighLoad: Go-сервис принимает потоковые метрики (симуляция IoT/API), кэширует события в Redis и выполняет простую статистическую аналитику нагрузки:

- Сглаживание: rolling average по окну **50** последних значений CPU по устройству.
- Детекция аномалий: **z-score** по скользящему окну (предпочтительно по историческим значениям), порог **|z| > 2σ**.
- Мониторинг: метрики Prometheus + готовые манифесты для Prometheus/Grafana.
- Kubernetes: Deployment/Service/Ingress + HPA (CPU/Memory).

Требования и целевой стек описаны в `HL.txt`.

## Архитектура

Поток данных:

1. `POST /api/metrics` — приём события.
2. Событие ставится в очередь и обрабатывается воркерами (фиксированный пул):
   - запись CPU в память (sliding window),
   - best-effort кэширование события в Redis (TTL 10 минут),
   - расчёт rolling average и z-score,
   - сохранение последнего результата и списка аномалий.
3. `GET /api/analyze` — выдача последнего снапшота аналитики по устройству.
4. `GET /api/anomalies` — список последних аномалий.
5. `GET /metrics` — эндпоинт Prometheus.

## API

### POST `/api/metrics`
Принимает JSON:

```json
{
  "timestamp": 1700000000,
  "device_id": "device_001",
  "cpu": 42.1,
  "rps": 320,
  "memory": 61.2
}
```

- `timestamp` — Unix seconds (если 0, выставляется на сервере).

Ответ: `202 Accepted` (если очередь переполнена — `503`).

### GET `/api/analyze?device_id=...`
Возвращает rolling average + (если есть) последний рассчитанный результат по устройству.

### GET `/api/anomalies?limit=100`
Возвращает последние `N` аномалий (по умолчанию 100, максимум 500).

### GET `/health`
Liveness/readiness. Redis считается опциональным: при недоступности статус будет `degraded`, но сервис продолжит обрабатывать события.

## Переменные окружения

- `PORT` — порт HTTP-сервера (по умолчанию `8080`).
- `REDIS_ADDR` — адрес Redis (по умолчанию `localhost:6379`).
- `WORKERS` — число воркеров обработки очереди (по умолчанию `NumCPU`, минимум 2).
- `QUEUE_SIZE` — размер очереди приёма метрик (по умолчанию `8192`).

## Prometheus-метрики

- `highload_requests_total{endpoint="..."}` — количество HTTP-запросов по endpoint.
- `highload_request_duration_seconds_bucket{endpoint="..."}` — гистограмма latency по endpoint.
- `highload_metrics_processed_total` — сколько событий обработано.
- `highload_anomalies_detected_total` — сколько аномалий обнаружено.
- `highload_current_rps` — последнее наблюдаемое значение RPS из входящих событий.
- `highload_ingest_queue_depth` — текущая глубина очереди.

## Локальный запуск

### 1) Go (без Docker)

```bash
go run main.go
```

Проверка:

```bash
curl -s http://localhost:8080/health
```

### 2) Docker Compose

```bash
docker-compose up -d --build
```

## Kubernetes (Minikube)

1) Поднять кластер:

```bash
minikube start --cpus=2 --memory=4g --driver=docker
```

2) Собрать и загрузить образ в Minikube:

```bash
bash scripts/build.sh
```

3) Развернуть манифесты:

```bash
bash scripts/deploy.sh
```

4) Порт-форвардинг:

```bash
kubectl port-forward svc/highload-service 8080:80
kubectl port-forward svc/prometheus 9090:9090
kubectl port-forward svc/grafana 3000:3000
```

### Ingress

Ingress-манифест ориентирован на `highload.local`. Для Minikube:

```bash
MINIKUBE_IP=$(minikube ip)
# добавьте строку в /etc/hosts (Linux/macOS) или hosts (Windows)
# $MINIKUBE_IP highload.local
```

## Тестирование

### Простой тест API

```bash
bash tests/simple_test.sh
```

### Нагрузочный тест (1000 RPS)

```bash
python3 tests/load_test.py
```

Примечания:
- В локальной среде 1000 RPS может упираться в железо/сетевой стек и в Python-клиент.
- Для более точного профилирования используйте `ab`, `wrk` или `locust`.

