import csv
import io
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import requests

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


AIRPORTS_URL = "https://ourairports.com/data/airports.csv"
US_STATE_TIMEZONES = {
    "US-AL": "America/Chicago",
    "US-AK": "America/Anchorage",
    "US-AZ": "America/Phoenix",
    "US-AR": "America/Chicago",
    "US-CA": "America/Los_Angeles",
    "US-CO": "America/Denver",
    "US-CT": "America/New_York",
    "US-DC": "America/New_York",
    "US-DE": "America/New_York",
    "US-FL": "America/New_York",
    "US-GA": "America/New_York",
    "US-HI": "Pacific/Honolulu",
    "US-IA": "America/Chicago",
    "US-ID": "America/Denver",
    "US-IL": "America/Chicago",
    "US-IN": "America/New_York",
    "US-KS": "America/Chicago",
    "US-KY": "America/New_York",
    "US-LA": "America/Chicago",
    "US-MA": "America/New_York",
    "US-MD": "America/New_York",
    "US-ME": "America/New_York",
    "US-MI": "America/New_York",
    "US-MN": "America/Chicago",
    "US-MO": "America/Chicago",
    "US-MS": "America/Chicago",
    "US-MT": "America/Denver",
    "US-NC": "America/New_York",
    "US-ND": "America/Chicago",
    "US-NE": "America/Chicago",
    "US-NH": "America/New_York",
    "US-NJ": "America/New_York",
    "US-NM": "America/Denver",
    "US-NV": "America/Los_Angeles",
    "US-NY": "America/New_York",
    "US-OH": "America/New_York",
    "US-OK": "America/Chicago",
    "US-OR": "America/Los_Angeles",
    "US-PA": "America/New_York",
    "US-RI": "America/New_York",
    "US-SC": "America/New_York",
    "US-SD": "America/Chicago",
    "US-TN": "America/Chicago",
    "US-TX": "America/Chicago",
    "US-UT": "America/Denver",
    "US-VA": "America/New_York",
    "US-VT": "America/New_York",
    "US-WA": "America/Los_Angeles",
    "US-WI": "America/Chicago",
    "US-WV": "America/New_York",
    "US-WY": "America/Denver",
    "US-PR": "America/Puerto_Rico",
    "US-VI": "America/St_Thomas",
    "US-GU": "Pacific/Guam",
    "US-MP": "Pacific/Saipan",
}

BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"

if load_dotenv is not None:
    load_dotenv(ENV_PATH)

STG_SCHEMA = os.getenv("POSTGRES_STG_SCHEMA", "team_kkkk_stg")


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        dbname=os.getenv("POSTGRES_DB", "flights_dw"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def get_timezone(row):
    iso_region = row.get("iso_region")
    if iso_region in US_STATE_TIMEZONES:
        return US_STATE_TIMEZONES[iso_region]
    return "UTC"


def main():
    response = requests.get(AIRPORTS_URL, timeout=60)
    response.raise_for_status()

    reader = csv.DictReader(io.StringIO(response.text))
    loaded_at = datetime.now(timezone.utc)

    rows = []
    for row in reader:
        rows.append((
            row.get("id"),
            row.get("ident"),
            row.get("type"),
            row.get("name"),
            row.get("latitude_deg"),
            row.get("longitude_deg"),
            row.get("elevation_ft"),
            row.get("continent"),
            row.get("iso_country"),
            row.get("iso_region"),
            row.get("municipality"),
            row.get("scheduled_service"),
            row.get("gps_code"),
            row.get("iata_code"),
            row.get("local_code"),
            row.get("home_link"),
            row.get("wikipedia_link"),
            row.get("keywords"),
            get_timezone(row),
            loaded_at,
        ))

    sql = """
        insert into {schema}.airports_raw (
            id,
            ident,
            type,
            name,
            latitude_deg,
            longitude_deg,
            elevation_ft,
            continent,
            iso_country,
            iso_region,
            municipality,
            scheduled_service,
            gps_code,
            iata_code,
            local_code,
            home_link,
            wikipedia_link,
            keywords,
            timezone_name,
            loaded_at
        )
        values (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )
    """.format(schema=STG_SCHEMA)

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f"truncate table {STG_SCHEMA}.airports_raw")
            cur.executemany(sql, rows)

    print(f"Loaded {len(rows)} airport rows")


if __name__ == "__main__":
    main()
