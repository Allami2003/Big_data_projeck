import os
import pandas as pd
import plotly.express as px
import streamlit as st
import psycopg2

import streamlit as st
from streamlit_autorefresh import st_autorefresh

# Настройка страницы — обязательно первой командой Streamlit
st.set_page_config(
    page_title="Мониторинг веб-сервиса",
    layout="wide"
)

# Автоматическое обновление каждые 5 секунд
st_autorefresh(
    interval=5000,
    key="dashboard_refresh"
)

st.title("Потоковый мониторинг веб-сервиса")
st.caption("Данные поступают из Nginx и синтетического генератора через Kafka и Spark Structured Streaming.")

def conn():
    return psycopg2.connect(host=os.getenv("DB_HOST","postgres"),
        port=os.getenv("DB_PORT","5432"), dbname=os.getenv("DB_NAME","webmonitor"),
        user=os.getenv("DB_USER","monitor"), password=os.getenv("DB_PASSWORD","monitorpass"))

@st.cache_data(ttl=3)
def load_data():
    with conn() as c:
        events = pd.read_sql("""
          SELECT event_time, status_code, latency_ms, source, url
          FROM request_events ORDER BY event_time DESC LIMIT 10000
        """, c)
        metrics = pd.read_sql("""
          SELECT window_start, requests, errors_5xx, errors_4xx, error_rate_pct,
                 avg_latency_ms, p95_latency_ms, requests_per_sec
          FROM window_metrics ORDER BY window_start DESC LIMIT 500
        """, c)
        alerts = pd.read_sql("""
          SELECT created_at, severity, alert_type, description
          FROM alerts ORDER BY created_at DESC LIMIT 100
        """, c)
    return events, metrics, alerts

try:
    events, metrics, alerts = load_data()
except Exception as e:
    st.error(f"Не удалось подключиться к PostgreSQL: {e}")
    st.stop()

if events.empty:
    st.info("Пока нет событий. Откройте http://localhost:8080 или запустите синтетический генератор.")
    st.stop()

now = pd.Timestamp.now(tz="UTC")
recent = events[events.event_time >= now - pd.Timedelta(minutes=1)]
c1,c2,c3,c4 = st.columns(4)
c1.metric("Запросов за минуту", f"{len(recent):,}")
c2.metric("Ошибок 5xx за минуту", f"{int((recent.status_code >= 500).sum()):,}")
c3.metric("Среднее время ответа", f"{recent.latency_ms.mean():.1f} мс" if len(recent) else "—")
c4.metric("Всего сохранено", f"{len(events):,}")

st.subheader("Количество запросов и ошибки по временным окнам")
if not metrics.empty:
    m = metrics.sort_values("window_start")
    fig = px.line(m, x="window_start", y=["requests","errors_5xx"],
                  labels={"value":"Количество","window_start":"Время","variable":"Показатель"})
    st.plotly_chart(fig, use_container_width=True)
    left,right = st.columns(2)
    with left:
        st.subheader("HTTP-ответы")
        codes = events.assign(status_group=events.status_code.astype(str).str[0] + "xx").groupby("status_group").size().reset_index(name="count")
        st.plotly_chart(px.pie(codes, names="status_group", values="count", title="Распределение кодов"), use_container_width=True)
    with right:
        st.subheader("Время ответа")
        st.plotly_chart(px.line(m, x="window_start", y=["avg_latency_ms","p95_latency_ms"],
            labels={"value":"мс","window_start":"Время","variable":"Метрика"}), use_container_width=True)

st.subheader("Последние обнаруженные аномалии")
if alerts.empty:
    st.success("Аномалии не обнаружены.")
else:
    st.dataframe(alerts, use_container_width=True, hide_index=True)

st.subheader("Последние HTTP-события")
st.dataframe(events.head(100), use_container_width=True, hide_index=True)
if st.button("Обновить данные"):
    load_data.clear()
    st.rerun()
