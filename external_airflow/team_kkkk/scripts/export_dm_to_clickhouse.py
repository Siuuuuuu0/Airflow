import json
import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg2
import psycopg2.extras
import requests

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


BASE_DIR = Path(__file__).resolve().parent.parent
if load_dotenv is not None:
    load_dotenv(BASE_DIR / ".env")

DM_SCHEMA = os.getenv("POSTGRES_DM_SCHEMA", "team_kkkk_dm")

DM_PERFORMANCE_COLUMNS = [
    "flight_dt",
    "origin_airport_dk",
    "origin_airport_name",
    "origin_region",
    "origin_city",
    "carrier_code",
    "total_flights_cnt",
    "completed_flights_cnt",
    "cancelled_flights_cnt",
    "cancellation_rate_pct",
    "delayed_dep_flights_cnt",
    "dep_delay_rate_pct",
    "avg_dep_delay_min",
    "avg_arr_delay_min",
    "avg_distance",
    "carrier_delay_total_min",
    "weather_delay_total_min",
    "nas_delay_total_min",
    "security_delay_total_min",
    "late_aircraft_total_min",
    "processed_dttm",
]


def pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "flights_dw"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def ch_settings():
    return {
        "host": os.getenv("CLICKHOUSE_HOST", ""),
        "port": int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        "database": os.getenv("CLICKHOUSE_DATABASE", "default"),
        "user": os.getenv("CLICKHOUSE_USER", ""),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "table": os.getenv(
            "CLICKHOUSE_DM_PERFORMANCE_TABLE",
            f"{os.getenv('CLICKHOUSE_TABLE_PREFIX', 'team_kkkk')}_dm_airport_daily_performance",
        ),
    }


def ch_query(sql, data=None):
    settings = ch_settings()
    url = f"http://{settings['host']}:{settings['port']}/"
    params = {
        "database": settings["database"],
        "user": settings["user"],
        "password": settings["password"],
    }
    response = requests.post(url, params=params, data=data or sql.encode("utf-8"), timeout=120)
    if response.status_code >= 400:
        raise RuntimeError(f"ClickHouse error {response.status_code}: {response.text}")
    return response.text


def normalize_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    return value


def create_clickhouse_table():
    table = ch_settings()["table"]
    ch_query(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            flight_dt Date,
            origin_airport_dk String,
            origin_airport_name Nullable(String),
            origin_region Nullable(String),
            origin_city Nullable(String),
            carrier_code String,
            total_flights_cnt UInt64,
            completed_flights_cnt UInt64,
            cancelled_flights_cnt UInt64,
            cancellation_rate_pct Nullable(Float64),
            delayed_dep_flights_cnt UInt64,
            dep_delay_rate_pct Nullable(Float64),
            avg_dep_delay_min Nullable(Float64),
            avg_arr_delay_min Nullable(Float64),
            avg_distance Nullable(Float64),
            carrier_delay_total_min Float64,
            weather_delay_total_min Float64,
            nas_delay_total_min Float64,
            security_delay_total_min Float64,
            late_aircraft_total_min Float64,
            processed_dttm DateTime
        )
        ENGINE = MergeTree
        ORDER BY (flight_dt, origin_airport_dk, carrier_code)
        """
    )


def truncate_clickhouse_table():
    ch_query(f"TRUNCATE TABLE {ch_settings()['table']}")


def insert_batch(rows):
    if not rows:
        return

    table = ch_settings()["table"]
    json_lines = []
    for row in rows:
        json_lines.append(json.dumps({key: normalize_value(row[key]) for key in DM_PERFORMANCE_COLUMNS}))

    payload = f"INSERT INTO {table} FORMAT JSONEachRow\n" + "\n".join(json_lines)
    ch_query(payload, data=payload.encode("utf-8"))


def export_dm_airport_daily_performance():
    create_clickhouse_table()
    truncate_clickhouse_table()

    sql = f"""
        SELECT {", ".join(DM_PERFORMANCE_COLUMNS)}
        FROM {DM_SCHEMA}.dm_airport_daily_performance
        ORDER BY flight_dt, origin_airport_dk, carrier_code
    """

    total = 0
    with pg_connection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            while True:
                rows = cur.fetchmany(5000)
                if not rows:
                    break
                insert_batch(rows)
                total += len(rows)

    print(f"Exported {total} rows to ClickHouse table {ch_settings()['table']}")


def main():
    export_dm_airport_daily_performance()


if __name__ == "__main__":
    main()
