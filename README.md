# Система потокового мониторинга веб-сервиса

Проект расширяет исходную связку Kafka + PySpark: добавлены Nginx, отправитель журналов в Kafka, PostgreSQL и панель Streamlit/Plotly.

## Компоненты
- Nginx: принимает HTTP-запросы на `http://localhost:8080` и пишет access.log в JSON.
- log_shipper.py: читает новые строки Nginx access.log и публикует их в Kafka topic `web-logs`.
- producer.py: генератор синтетических событий.
- Kafka: транспорт событий.
- spark_streaming.py: сохраняет историю запросов и считает метрики по окнам.
- PostgreSQL: таблицы `request_events`, `window_metrics`, `alerts`.
- Streamlit: дашборд `http://localhost:8501`.

## Запуск
В PowerShell перейдите в папку, где лежит docker-compose.yml:
```powershell
docker compose up -d --build
docker compose ps
```
Откройте веб-сервер и создайте несколько запросов:
```powershell
curl.exe http://localhost:8080/
curl.exe http://localhost:8080/error/500
curl.exe http://localhost:8080/error/503
```
Запустите Spark в отдельном PowerShell:
```powershell
docker compose exec app python spark_streaming.py
```
Оставьте окно Spark открытым. Откройте дашборд:
`http://localhost:8501`

## Синтетическая нагрузка
В новом PowerShell:
```powershell
docker compose exec app python producer.py --rate 10 --duration 120
```
Проверка всплеска 5xx:
```powershell
docker compose exec app python producer.py --rate 20 --duration 120 --error-rate 0.02 --burst-every 30 --burst-duration 12 --burst-error-rate 0.8
```
Проверка высокой нагрузки:
```powershell
docker compose exec app python producer.py --rate 20 --duration 60
```
Порог нагрузки по умолчанию — 100 запросов за 10 секунд. Для проверки можно изменить `LOAD_THRESHOLD` в `docker-compose.yml` на более низкое значение и пересобрать контейнер.
Проверка повышенной задержки:
```powershell
docker compose exec app python producer.py --rate 10 --duration 90 --latency-spike
```

## Пороговые условия
- высокая нагрузка: не менее 100 запросов за 10 секунд;
- всплеск серверных ошибок: не менее 3 ответов 5xx и доля 5xx не менее 30%;
- высокая задержка: среднее время ответа не менее 1000 мс.

Пороги можно менять переменными `LOAD_THRESHOLD`, `ERROR_COUNT_THRESHOLD`, `ERROR_RATE_THRESHOLD`, `LATENCY_THRESHOLD_MS` в секции `app` docker-compose.yml.

## Проверка данных в PostgreSQL
```powershell
docker compose exec postgres psql -U monitor -d webmonitor -c "SELECT COUNT(*) FROM request_events;"
docker compose exec postgres psql -U monitor -d webmonitor -c "SELECT * FROM alerts ORDER BY created_at DESC LIMIT 10;"
```

## Важные замечания
- Spark запускается внутри контейнера `app`, не в Windows.
- Kafka внутри Docker доступна по `kafka:9092`.
- Для запуска Spark инициализация Kafka-коннектора может потребовать интернет-доступ к Maven Central при первом старте.
- Checkpoint каталоги `spark_checkpoint/events` и `spark_checkpoint/metrics` раздельные.
- Nginx shipper начинает читать журнал с конца файла: события, записанные до запуска shipper, не отправляются повторно.
- Для учебной демонстрации один Kafka broker и одна репликация достаточны; это не production HA.
