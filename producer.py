"""Генератор синтетических HTTP-событий для тестирования мониторинга."""
import argparse, json, os, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

def ensure_topic(bootstrap, topic):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=10000)
    try:
        if topic not in admin.list_topics():
            try:
                admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--topic", default="web-logs")
    p.add_argument("--rate", type=float, default=10)
    p.add_argument("--duration", type=int, default=120)
    p.add_argument("--error-rate", type=float, default=0.02)
    p.add_argument("--latency-spike", action="store_true")
    p.add_argument("--burst-every", type=int, default=0)
    p.add_argument("--burst-duration", type=int, default=15)
    p.add_argument("--burst-error-rate", type=float, default=0.8)
    a = p.parse_args()
    if a.rate <= 0 or a.duration <= 0: p.error("rate и duration должны быть > 0")
    ensure_topic(a.bootstrap_servers, a.topic)
    producer = KafkaProducer(
        bootstrap_servers=a.bootstrap_servers,
        value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode("utf-8"),
        acks="all", retries=5, linger_ms=10
    )
    started, sent, next_send = time.monotonic(), 0, time.monotonic()
    print(f"[GENERATOR] {a.rate} событий/с в течение {a.duration} с", flush=True)
    try:
        while time.monotonic() - started < a.duration:
            elapsed = time.monotonic() - started
            burst = a.burst_every > 0 and elapsed % a.burst_every < a.burst_duration
            err_rate = a.burst_error_rate if burst else a.error_rate
            is_error = random.random() < err_rate
            status = random.choice([500, 502, 503]) if is_error else random.choices(
                [200, 201, 204, 301, 404], weights=[65, 10, 8, 7, 10])[0]
            latency = random.uniform(1200, 3500) if a.latency_spike else random.uniform(10, 350)
            if is_error: latency = random.uniform(500, 2500)
            event = {
                "event_time": datetime.now(timezone.utc).isoformat(),
                "request_id": uuid.uuid4().hex,
                "method": random.choice(["GET", "GET", "POST", "PUT", "DELETE"]),
                "url": random.choice(["/", "/catalog", "/api/orders", "/api/search", "/api/login"]),
                "status_code": status, "latency_ms": round(latency, 2),
                "client_ip": "127.0.0.1", "source": "synthetic"
            }
            producer.send(a.topic, value=event)
            sent += 1
            next_send += 1.0 / a.rate
            delay = next_send - time.monotonic()
            if delay > 0: time.sleep(delay)
            elif delay < -1: next_send = time.monotonic()
    except KeyboardInterrupt:
        print("[GENERATOR] остановлен пользователем")
    finally:
        producer.flush(); producer.close()
        print(f"[GENERATOR] отправлено событий: {sent}", flush=True)

if __name__ == "__main__": main()
