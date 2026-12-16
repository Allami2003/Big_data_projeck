
import os
import pandas as pd
import plotly.express as px
import streamlit as st

from pyspark.sql import SparkSession
from datetime import date

from pyspark.sql.functions import (
    col,
    to_date,
    min as spark_min,
    max as spark_max
)

st.set_page_config(
    page_title="Анализ HDFS Parquet",
    layout="wide"
)

st.title("Анализ данных HDFS")
st.caption("Просмотр и анализ HTTP-событий, сохранённых Spark Structured Streaming в формате Parquet.")

HDFS_PATH = os.getenv(
    "HDFS_PARQUET_PATH",
    "hdfs://namenode:9000/data/web-logs/parquet"
)


@st.cache_resource
def get_spark():
    spark = (
        SparkSession.builder
        .appName("HDFSStreamlitDashboard")
        .master("local[*]")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

@st.cache_data(ttl=60)
def get_date_bounds():
    spark = get_spark()
    df = spark.read.parquet(HDFS_PATH)

    bounds = df.select(
        spark_min(to_date("event_time")).alias("min_date"),
        spark_max(to_date("event_time")).alias("max_date")
    ).first()

    return bounds["min_date"], bounds["max_date"]

@st.cache_data(ttl=15)
def load_data(start_date, end_date):
    spark = get_spark()
    df = spark.read.parquet(HDFS_PATH)

    total_count = df.count()

    filtered_df = df.filter(
        to_date(col("event_time")).between(
            start_date.isoformat(),
            end_date.isoformat()
        )
    )

    filtered_count = filtered_df.count()

    events = (
        filtered_df
        .orderBy(col("event_time").desc())
        .limit(10000)
        .toPandas()
    )

    return events, total_count, filtered_count


if st.button("Обновить данные"):
    load_data.clear()
    get_date_bounds.clear()

try:
    min_date, max_date = get_date_bounds()

    if min_date is None or max_date is None:
        st.info("В HDFS пока нет записей.")
        st.stop()

    st.sidebar.header("Фильтры")

    date_range = st.sidebar.date_input(
        "Период анализа",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date
    )

    if len(date_range) != 2:
        st.warning("Выберите начальную и конечную даты.")
        st.stop()

    start_date, end_date = date_range

    if start_date > end_date:
        st.warning("Начальная дата не может быть позже конечной.")
        st.stop()

    with st.spinner("Чтение Parquet из HDFS..."):
        events, total_count, filtered_count = load_data(
            start_date,
            end_date
        )

except Exception as e:
    st.error(f"Не удалось прочитать данные из HDFS: {e}")
    st.stop()

if events.empty:
    st.info("За выбранный период записей нет.")
    st.stop()


events["event_time"] = pd.to_datetime(
    events["event_time"], utc=True, errors="coerce"
)

# Фильтры
st.sidebar.header("Фильтры")

if "status_code" in events.columns:
    statuses = sorted(events["status_code"].dropna().unique().tolist())
    selected_statuses = st.sidebar.multiselect(
        "HTTP-статус",
        statuses,
        default=statuses
    )
    filtered = events[
        events["status_code"].isin(selected_statuses)
    ]
else:
    filtered = events.copy()

if "method" in filtered.columns:
    methods = sorted(filtered["method"].dropna().unique().tolist())
    selected_methods = st.sidebar.multiselect(
        "Метод запроса",
        methods,
        default=methods
    )
    filtered = filtered[filtered["method"].isin(selected_methods)]

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Всего записей в HDFS",
    f"{total_count:,}"
)

c2.metric(
    "За выбранный период",
    f"{filtered_count:,}"
)

c3.metric(
    "Отображается записей",
    f"{len(events):,}"
)

if "status_code" in events.columns:
    errors = events["status_code"].ge(500).sum()
    c4.metric(
        "Ошибок 5xx в выборке",
        f"{errors:,}"
    )

# Распределение HTTP-статусов
if "status_code" in filtered.columns:
    st.subheader("Распределение HTTP-статусов")

    codes = (
        filtered["status_code"]
        .value_counts()
        .sort_index()
        .reset_index()
    )
    codes.columns = ["status_code", "count"]

    st.plotly_chart(
        px.bar(
            codes,
            x="status_code",
            y="count",
            labels={
                "status_code": "HTTP-код",
                "count": "Количество запросов"
            }
        ),
        use_container_width=True
    )

# Динамика запросов
if "event_time" in filtered.columns:
    st.subheader("Динамика HTTP-запросов")

    timeline = (
        filtered.dropna(subset=["event_time"])
        .set_index("event_time")
        .resample("1min")
        .size()
        .reset_index(name="requests")
    )

    st.plotly_chart(
        px.line(
            timeline,
            x="event_time",
            y="requests",
            labels={
                "event_time": "Время",
                "requests": "Количество запросов"
            }
        ),
        use_container_width=True
    )

# Время ответа
if "latency_ms" in filtered.columns:
    st.subheader("Время ответа")

    latency = filtered["latency_ms"].dropna()

    if not latency.empty:
        a, b = st.columns(2)
        a.metric("Среднее время ответа", f"{latency.mean():.2f} мс")
        b.metric("95-й перцентиль", f"{latency.quantile(0.95):.2f} мс")

        st.plotly_chart(
            px.histogram(
                filtered,
                x="latency_ms",
                nbins=40,
                labels={"latency_ms": "Время ответа, мс"}
            ),
            use_container_width=True
        )

# Таблица
st.subheader("Последние HTTP-события")
st.dataframe(
    filtered.head(500),
    use_container_width=True,
    hide_index=True
)

st.caption(f"Источник данных: {HDFS_PATH}")
st.caption("Отображается не более 10 000 последних записей.")
