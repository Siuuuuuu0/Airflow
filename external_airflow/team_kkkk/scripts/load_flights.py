import argparse
import csv
import gzip
import os
from datetime import date, datetime, timezone
from io import TextIOWrapper
from pathlib import Path

import boto3
import psycopg2

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


BASE_DIR = Path(__file__).resolve().parent.parent
if load_dotenv is not None:
    load_dotenv(BASE_DIR / ".env")

STG_SCHEMA = os.getenv("POSTGRES_STG_SCHEMA", "team_kkkk_stg")

RAW_COLUMNS = [
    "flight_dt",
    "carrier_code",
    "tail_num",
    "carrier_flight_number",
    "origin_code",
    "origin_city_name",
    "dest_code",
    "dest_city_name",
    "scheduled_dep_tm",
    "scheduled_arr_tm",
    "dep_delay_min",
    "arr_delay_min",
    "cancelled",
    "cancellation_code",
    "distance",
    "carrier_delay_min",
    "weather_delay_min",
    "nas_delay_min",
    "security_delay_min",
    "late_aircraft_min",
]

COLUMN_MAPPING = {
    "flight_dt": "FlightDate",
    "carrier_code": "Reporting_Airline",
    "tail_num": "Tail_Number",
    "carrier_flight_number": "Flight_Number_Reporting_Airline",
    "origin_code": "Origin",
    "origin_city_name": None,
    "dest_code": "Dest",
    "dest_city_name": None,
    "scheduled_dep_tm": "CRSDepTime",
    "scheduled_arr_tm": "CRSArrTime",
    "dep_delay_min": "DepDelayMinutes",
    "arr_delay_min": "ArrDelayMinutes",
    "cancelled": "Cancelled",
    "cancellation_code": "CancellationCode",
    "distance": "Distance",
    "carrier_delay_min": "CarrierDelay",
    "weather_delay_min": "WeatherDelay",
    "nas_delay_min": "NASDelay",
    "security_delay_min": "SecurityDelay",
    "late_aircraft_min": "LateAircraftDelay",
}


def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "flights_dw"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("S3_SECRET_ACCESS_KEY"),
    )


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Load date in YYYY-MM-DD format")
    return parser.parse_args()


def list_files(client, bucket, prefix):
    response = client.list_objects_v2(
        Bucket=bucket,
        Prefix=prefix,
    )

    keys = []
    for obj in response.get("Contents", []):
        key = obj["Key"]
        if key.endswith(".csv.gz"):
            keys.append(key)

    return keys


def normalize_row(row):
    result = {}

    for target_column in RAW_COLUMNS:
        source_column = COLUMN_MAPPING.get(target_column)

        if source_column is None:
            result[target_column] = ""
        else:
            result[target_column] = row.get(source_column, "")

    return result


def insert_rows(cur, rows):
    columns = ["load_dt", "source_key"] + RAW_COLUMNS + ["loaded_at"]

    placeholders = ", ".join(["%s"] * len(columns))
    column_names = ", ".join(columns)

    sql = f"""
        insert into {STG_SCHEMA}.flights_raw ({column_names})
        values ({placeholders})
    """

    cur.executemany(sql, rows)


def main():
    args = parse_args()
    load_dt = date.fromisoformat(args.date)

    bucket = os.getenv("S3_SOURCE_BUCKET", "gsbdwhdata")
    source_prefix = os.getenv("S3_SOURCE_PREFIX", "flights_us_data").strip("/")
    prefix = f"{source_prefix}/{load_dt.isoformat()}/"

    s3 = get_s3_client()
    keys = list_files(s3, bucket, prefix)

    if not keys:
        raise RuntimeError(f"No csv.gz files found in s3://{bucket}/{prefix}")

    loaded_at = datetime.now(timezone.utc)
    total_rows = 0

    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"delete from {STG_SCHEMA}.flights_raw where load_dt = %s",
                (load_dt,),
            )

            for key in keys:
                print(f"Loading s3://{bucket}/{key}")

                response = s3.get_object(Bucket=bucket, Key=key)

                with gzip.GzipFile(fileobj=response["Body"]) as gz:
                    text_file = TextIOWrapper(gz, encoding="utf-8-sig")
                    reader = csv.DictReader(text_file)

                    batch = []

                    for row in reader:
                        normalized = normalize_row(row)

                        values = [
                            load_dt,
                            key,
                        ]

                        for column in RAW_COLUMNS:
                            values.append(normalized[column])

                        values.append(loaded_at)
                        batch.append(tuple(values))

                        if len(batch) >= 5000:
                            insert_rows(cur, batch)
                            total_rows += len(batch)
                            batch = []

                    if batch:
                        insert_rows(cur, batch)
                        total_rows += len(batch)

    print(f"Loaded {total_rows} flight rows for {load_dt}")


if __name__ == "__main__":
    main()
