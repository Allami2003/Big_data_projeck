"""Spark Structured Streaming: история запросов, оконные метрики и аномалии."""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, count, expr, from_json, percentile_approx, sum as Fsum,
    to_timestamp, when, window, round as Fround, lit
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "web-logs")
CHECKPOINT = "/app/spark_checkpoint"
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "10"))
LOAD_THRESHOLD = int(os.getenv("LOAD_THRESHOLD", "100"))
ERROR_COUNT_THRESHOLD = int(os.getenv("ERROR_COUNT_THRESHOLD", "3"))
ERROR_RATE_THRESHOLD = float(os.getenv("ERROR_RATE_THRESHOLD", "30"))
LATENCY_THRESHOLD_MS = float(os.getenv("LATENCY_THRESHOLD_MS", "1000"))
HDFS_OUTPUT = os.getenv(
    "HDFS_OUTPUT",
    "hdfs://namenode:9000/data/web-logs/parquet"
)
HDFS_CHECKPOINT = os.getenv(
    "HDFS_CHECKPOINT",
    "hdfs://namenode:9000/checkpoints/spark/web-logs-parquet"
)

SCHEMA = StructType([
    StructField("event_time", StringType(), True),
    StructField("request_id", StringType(), True),
    StructField("method", StringType(), True),
    StructField("url", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("latency_ms", DoubleType(), True),
    StructField("client_ip", StringType(), True),
    StructField("source", StringType(), True),
])

def db_connect():
    import psycopg2
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "postgres"), port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "webmonitor"), user=os.getenv("DB_USER", "monitor"),
        password=os.getenv("DB_PASSWORD", "monitorpass")
    )

def save_events(batch_df, batch_id):
    rows = batch_df.select(
        "event_time", "request_id", "method", "url", "status_code",
        "latency_ms", "client_ip", "source"
    ).collect()
    if not rows: return
    conn = db_connect()
    try:
        with conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO request_events
                (event_time, request_id, method, url, status_code, latency_ms, client_ip, source)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """, [tuple(r) for r in rows])
        conn.commit()
        print(f"[DB] batch={batch_id}: сохранено событий {len(rows)}", flush=True)
    finally: conn.close()

def save_metrics(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows: return
    conn = db_connect()
    try:
        with conn.cursor() as cur:
            for r in rows:
                vals = (r.window_start, r.window_end, int(r.requests), int(r.errors_5xx),
                        int(r.errors_4xx), float(r.error_rate_pct), float(r.avg_latency_ms or 0),
                        float(r.p95_latency_ms or 0), float(r.requests_per_sec))
                cur.execute("""
                    INSERT INTO window_metrics
                    (window_start,window_end,requests,errors_5xx,errors_4xx,error_rate_pct,
                     avg_latency_ms,p95_latency_ms,requests_per_sec)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT(window_start,window_end) DO UPDATE SET
                    requests=EXCLUDED.requests, errors_5xx=EXCLUDED.errors_5xx,
                    errors_4xx=EXCLUDED.errors_4xx, error_rate_pct=EXCLUDED.error_rate_pct,
                    avg_latency_ms=EXCLUDED.avg_latency_ms, p95_latency_ms=EXCLUDED.p95_latency_ms,
                    requests_per_sec=EXCLUDED.requests_per_sec
                """, vals)
                alerts = []
                if r.requests >= LOAD_THRESHOLD:
                    alerts.append(("HIGH_LOAD", "WARNING",
                        f"Высокая нагрузка: {r.requests} запросов за {WINDOW_SECONDS} секунд",
                        float(r.requests)))
                if r.errors_5xx >= ERROR_COUNT_THRESHOLD and r.error_rate_pct >= ERROR_RATE_THRESHOLD:
                    alerts.append(("HTTP_5XX_SPIKE", "CRITICAL",
                        f"Всплеск HTTP 5xx: {r.errors_5xx} ошибок ({r.error_rate_pct:.1f}%)",
                        float(r.error_rate_pct)))
                if r.avg_latency_ms is not None and r.avg_latency_ms >= LATENCY_THRESHOLD_MS:
                    alerts.append(("HIGH_LATENCY", "WARNING",
                        f"Высокое среднее время ответа: {r.avg_latency_ms:.1f} мс",
                        float(r.avg_latency_ms)))
                for typ, severity, desc, value in alerts:
                    cur.execute("""
                        INSERT INTO alerts(window_start,window_end,alert_type,severity,description,metric_value)
                        VALUES (%s,%s,%s,%s,%s,%s)
                        ON CONFLICT(window_start,alert_type) DO NOTHING
                    """, (r.window_start, r.window_end, typ, severity, desc, value))
                    print(f"[ALERT] {severity} {typ}: {desc}", flush=True)
        conn.commit()
        print(f"[METRICS] batch={batch_id}: окон обработано {len(rows)}", flush=True)
    finally: conn.close()

def main():
    spark = (SparkSession.builder.appName("WebServiceAnomalyMonitoring")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", TOPIC).option("startingOffsets", "latest")
        .option("failOnDataLoss", "false").load())
    parsed = (raw.select(from_json(col("value").cast("string"), SCHEMA).alias("e"))
        .where(col("e").isNotNull()).select("e.*")
        .withColumn("event_time", to_timestamp("event_time"))
        .filter(col("event_time").isNotNull() & col("status_code").isNotNull())
        .withColumn("latency_ms", col("latency_ms").cast("double"))
        .withColumn("source", when(col("source").isNull(), lit("unknown")).otherwise(col("source")))
        .withWatermark("event_time", "30 seconds"))

    q_events = (parsed.writeStream.outputMode("append")
        .foreachBatch(save_events).option("checkpointLocation", CHECKPOINT + "/events")
        .trigger(processingTime="2 seconds").start())

    metrics = (parsed.groupBy(window(col("event_time"), f"{WINDOW_SECONDS} seconds"))
        .agg(
            count("*").alias("requests"),
            Fsum(when(col("status_code") >= 500, 1).otherwise(0)).alias("errors_5xx"),
            Fsum(when((col("status_code") >= 400) & (col("status_code") < 500), 1).otherwise(0)).alias("errors_4xx"),
            Fround(avg("latency_ms"), 2).alias("avg_latency_ms"),
            percentile_approx("latency_ms", 0.95, 100).alias("p95_latency_ms")
        )
        .withColumn("error_rate_pct", Fround(col("errors_5xx") / col("requests") * 100, 2))
        .withColumn("requests_per_sec", Fround(col("requests") / lit(float(WINDOW_SECONDS)), 2))
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"),
                "requests", "errors_5xx", "errors_4xx", "error_rate_pct",
                "avg_latency_ms", "p95_latency_ms", "requests_per_sec"))

    q_metrics = (metrics.writeStream.outputMode("append")
        .foreachBatch(save_metrics).option("checkpointLocation", CHECKPOINT + "/metrics")
        .trigger(processingTime="2 seconds").start())
    
    q_hdfs = (parsed.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", HDFS_OUTPUT)
        .option("checkpointLocation", HDFS_CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .start())
    
    print("[SPARK] Мониторинг запущен. Ожидание событий Kafka...", flush=True)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("[SPARK] Остановка...", flush=True)
    finally:
        q_events.stop()
        q_metrics.stop()
        q_hdfs.stop()
        spark.stop()

if __name__ == "__main__":
    main()
