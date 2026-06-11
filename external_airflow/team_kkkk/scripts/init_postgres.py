import os
from pathlib import Path

import psycopg2

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


BASE_DIR = Path(__file__).resolve().parent.parent
if load_dotenv is not None:
    load_dotenv(BASE_DIR / ".env")

STG_SCHEMA = os.getenv("POSTGRES_STG_SCHEMA", "team_kkkk_stg")
DDS_SCHEMA = os.getenv("POSTGRES_DDS_SCHEMA", "team_kkkk_dds")
DM_SCHEMA = os.getenv("POSTGRES_DM_SCHEMA", "team_kkkk_dm")


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "flights_dw"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def main():
    sql = f"""
        CREATE SCHEMA IF NOT EXISTS {STG_SCHEMA};
        CREATE SCHEMA IF NOT EXISTS {DDS_SCHEMA};
        CREATE SCHEMA IF NOT EXISTS {DM_SCHEMA};

        CREATE TABLE IF NOT EXISTS {STG_SCHEMA}.airports_raw (
            id TEXT,
            ident TEXT,
            type TEXT,
            name TEXT,
            latitude_deg TEXT,
            longitude_deg TEXT,
            elevation_ft TEXT,
            continent TEXT,
            iso_country TEXT,
            iso_region TEXT,
            municipality TEXT,
            scheduled_service TEXT,
            gps_code TEXT,
            iata_code TEXT,
            local_code TEXT,
            home_link TEXT,
            wikipedia_link TEXT,
            keywords TEXT,
            timezone_name TEXT,
            loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS {STG_SCHEMA}.flights_raw (
            load_dt DATE NOT NULL,
            source_key TEXT NOT NULL,

            flight_dt TEXT,
            carrier_code TEXT,
            tail_num TEXT,
            carrier_flight_number TEXT,
            origin_code TEXT,
            origin_city_name TEXT,
            dest_code TEXT,
            dest_city_name TEXT,
            scheduled_dep_tm TEXT,
            scheduled_arr_tm TEXT,
            dep_delay_min TEXT,
            arr_delay_min TEXT,
            cancelled TEXT,
            cancellation_code TEXT,
            distance TEXT,
            carrier_delay_min TEXT,
            weather_delay_min TEXT,
            nas_delay_min TEXT,
            security_delay_min TEXT,
            late_aircraft_min TEXT,

            loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE INDEX IF NOT EXISTS ix_team_kkkk_flights_raw_load_dt
            ON {STG_SCHEMA}.flights_raw(load_dt);

        DO $$
        DECLARE
            item RECORD;
        BEGIN
            FOR item IN
                SELECT n.nspname, c.relname, c.relkind
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE (n.nspname, c.relname) IN (
                    ('{STG_SCHEMA}', 'stg_airports'),
                    ('{STG_SCHEMA}', 'stg_flights'),
                    ('{DDS_SCHEMA}', 'dim_airport'),
                    ('{DDS_SCHEMA}', 'fct_flights_completed'),
                    ('{DDS_SCHEMA}', 'fct_flights_cancelled'),
                    ('{DM_SCHEMA}', 'dm_airport_daily_performance'),
                    ('{DM_SCHEMA}', 'dm_delay_reasons_daily')
                )
            LOOP
                IF item.relkind IN ('v') THEN
                    EXECUTE format('DROP VIEW IF EXISTS %I.%I CASCADE', item.nspname, item.relname);
                ELSIF item.relkind IN ('m') THEN
                    EXECUTE format('DROP MATERIALIZED VIEW IF EXISTS %I.%I CASCADE', item.nspname, item.relname);
                ELSE
                    EXECUTE format('DROP TABLE IF EXISTS %I.%I CASCADE', item.nspname, item.relname);
                END IF;
            END LOOP;
        END $$;
    """

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)

    print(f"Initialized schemas and cleared dbt objects: {STG_SCHEMA}, {DDS_SCHEMA}, {DM_SCHEMA}")


if __name__ == "__main__":
    main()
