# Deploy package

Эта папка целиком загружается в:

```text
s3://gsb2024airflow/team_kkkk/
```

DAG:

```text
team_kkkk_flights_dwh_pipeline
```

Запуск без конфигурации обрабатывает папку S3 `flights_us_data/2026-03-01/`.

Запуск с другой датой:

```json
{
  "load_date": "2026-03-02"
}
```

Postgres подключается через Airflow connection:

```text
edu_dwh_postgres
```

Схемы проекта:

```text
team_kkkk_stg
team_kkkk_dds
team_kkkk_dm
```

Финальная ClickHouse-таблица:

```text
team_kkkk_dm_airport_daily_performance
```

Полная инструкция находится в корневом `README.md`.
