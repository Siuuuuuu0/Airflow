WITH flights AS (
    SELECT
        f.*,
        oa.timezone_name AS origin_timezone
    FROM {{ ref('stg_flights') }} f
    LEFT JOIN {{ ref('dim_airport') }} oa
        ON f.origin_airport_dk = oa.airport_dk
    WHERE f.is_cancelled = false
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

    sched_dttm_local + coalesce(dep_delay_min, 0) * interval '1 minute'
        AS flight_dttm_local,

    sched_dttm_local,

    origin_airport_dk,
    dest_airport_dk,
    carrier_code,
    tail_num,
    flight_dt,
    distance,

    dep_delay_min,
    arr_delay_min,

    carrier_delay_min,
    weather_delay_min,
    nas_delay_min,
    security_delay_min,
    late_aircraft_min,

    CASE
        WHEN greatest(
            coalesce(carrier_delay_min, 0),
            coalesce(weather_delay_min, 0),
            coalesce(nas_delay_min, 0),
            coalesce(security_delay_min, 0),
            coalesce(late_aircraft_min, 0)
        ) = 0
            THEN 'NO_DELAY'

        WHEN coalesce(carrier_delay_min, 0) = greatest(
            coalesce(carrier_delay_min, 0),
            coalesce(weather_delay_min, 0),
            coalesce(nas_delay_min, 0),
            coalesce(security_delay_min, 0),
            coalesce(late_aircraft_min, 0)
        )
            THEN 'CARRIER'

        WHEN coalesce(weather_delay_min, 0) = greatest(
            coalesce(carrier_delay_min, 0),
            coalesce(weather_delay_min, 0),
            coalesce(nas_delay_min, 0),
            coalesce(security_delay_min, 0),
            coalesce(late_aircraft_min, 0)
        )
            THEN 'WEATHER'

        WHEN coalesce(nas_delay_min, 0) = greatest(
            coalesce(carrier_delay_min, 0),
            coalesce(weather_delay_min, 0),
            coalesce(nas_delay_min, 0),
            coalesce(security_delay_min, 0),
            coalesce(late_aircraft_min, 0)
        )
            THEN 'NAS'

        WHEN coalesce(security_delay_min, 0) = greatest(
            coalesce(carrier_delay_min, 0),
            coalesce(weather_delay_min, 0),
            coalesce(nas_delay_min, 0),
            coalesce(security_delay_min, 0),
            coalesce(late_aircraft_min, 0)
        )
            THEN 'SECURITY'

        ELSE 'LATE_AIRCRAFT'
    END AS delay_reason_code,

    current_timestamp AS processed_dttm

FROM with_time
WHERE sched_dttm_local IS NOT NULL