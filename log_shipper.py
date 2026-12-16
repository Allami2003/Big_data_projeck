"""Читает JSON access.log Nginx и отправляет каждую запись в Kafka."""
import json
import os
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "web-logs")
LOG_PATH = os.getenv("NGINX_LOG_PATH", "/var/log/nginx/access.log")

def make_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode("utf-8"),
                acks="all",
                retries=10,
                linger_ms=20,
            )
        except KafkaError:
            print("[SHIPPER] Kafka пока недоступна, повтор через 3 секунды", flush=True)
            time.sleep(3)

def main():
    producer = make_producer()
    print(f"[SHIPPER] Чтение {LOG_PATH}; topic={TOPIC}", flush=True)
    while not os.path.exists(LOG_PATH):
        time.sleep(1)
    with open(LOG_PATH, "r", encoding="utf-8") as log:
        # Docker's shared-volume log may be a non-seekable stream; start at its current position.
        while True:
            line = log.readline()
            if not line:
                time.sleep(0.2)
                continue
            try:
                event = json.loads(line)
                # Время Nginx имеет ISO формат с часовым поясом.
                event["latency_ms"] = float(event.get("latency_ms", 0)) * 1000.0
                event["status_code"] = int(event.get("status_code", 0))
                event.setdefault("source", "nginx")
                producer.send(TOPIC, value=event)
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                print(f"[SHIPPER] Пропущена некорректная строка: {exc}", flush=True)

if __name__ == "__main__":
    main()
