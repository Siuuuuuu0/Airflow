WITH flights AS (
    SELECT
        f.*,
        oa.timezone_name AS origin_timezone
    FROM {{ ref('stg_flights') }} f
    LEFT JOIN {{ ref('dim_airport') }} oa
        ON f.origin_airport_dk = oa.airport_dk
    WHERE f.is_cancelled = true
),

prepared AS (
    SELECT
        *,

        lpad(scheduled_dep_tm, 4, '0') AS scheduled_dep_tm_padded,

        CASE
            WHEN scheduled_dep_tm IS NOT NULL
            THEN (lpad(scheduled_dep_tm, 4, '0')::int / 100)
            ELSE NULL
        END AS dep_hour,

        CASE
            WHEN scheduled_dep_tm IS NOT NULL
            THEN (lpad(scheduled_dep_tm, 4, '0')::int % 100)
            ELSE NULL
        END AS dep_minute
    FROM flights
),

with_time AS (
    SELECT
        *,

        (
            flight_dt::timestamp
            + make_interval(hours => dep_hour, mins => dep_minute)
        ) AT TIME ZONE coalesce(origin_timezone, 'UTC') AS sched_dttm_local

    FROM prepared
)

SELECT
    carrier_flight_num,
    sched_dttm_local,
    origin_airport_dk,
    dest_airport_dk,
    carrier_code,
    cancellation_code,
    flight_dt,
    current_timestamp AS processed_dttm
FROM with_time
WHERE sched_dttm_local IS NOT NULL