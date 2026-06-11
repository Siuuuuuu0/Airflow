WITH completed AS (
    SELECT
        flight_dt,
        origin_airport_dk,
        dest_airport_dk,
        carrier_code,

        1 AS completed_flights_cnt,
        0 AS cancelled_flights_cnt,

        CASE
            WHEN coalesce(dep_delay_min, 0) > 15 THEN 1
            ELSE 0
        END AS delayed_dep_flights_cnt,

        dep_delay_min,
        arr_delay_min,
        distance,

        carrier_delay_min,
        weather_delay_min,
        nas_delay_min,
        security_delay_min,
        late_aircraft_min
    FROM {{ ref('fct_flights_completed') }}
),

cancelled AS (
    SELECT
        flight_dt,
        origin_airport_dk,
        dest_airport_dk,
        carrier_code,

        0 AS completed_flights_cnt,
        1 AS cancelled_flights_cnt,

        0 AS delayed_dep_flights_cnt,

        null::numeric AS dep_delay_min,
        null::numeric AS arr_delay_min,
        null::numeric AS distance,

        null::numeric AS carrier_delay_min,
        null::numeric AS weather_delay_min,
        null::numeric AS nas_delay_min,
        null::numeric AS security_delay_min,
        null::numeric AS late_aircraft_min
    FROM {{ ref('fct_flights_cancelled') }}
),

unioned AS (
    SELECT * FROM completed
    UNION ALL
    SELECT * FROM cancelled
)

SELECT
    u.flight_dt,
    u.origin_airport_dk,
    a.airport_name AS origin_airport_name,
    a.iso_region AS origin_region,
    a.municipality AS origin_city,
    u.carrier_code,

    sum(completed_flights_cnt + cancelled_flights_cnt) AS total_flights_cnt,
    sum(completed_flights_cnt) AS completed_flights_cnt,
    sum(cancelled_flights_cnt) AS cancelled_flights_cnt,

    round(
        100.0 * sum(cancelled_flights_cnt)
        / nullif(sum(completed_flights_cnt + cancelled_flights_cnt), 0),
        2
    ) AS cancellation_rate_pct,

    sum(delayed_dep_flights_cnt) AS delayed_dep_flights_cnt,

    round(
        100.0 * sum(delayed_dep_flights_cnt)
        / nullif(sum(completed_flights_cnt), 0),
        2
    ) AS dep_delay_rate_pct,

    round(avg(dep_delay_min), 2) AS avg_dep_delay_min,
    round(avg(arr_delay_min), 2) AS avg_arr_delay_min,
    round(avg(distance), 2) AS avg_distance,

    sum(coalesce(carrier_delay_min, 0)) AS carrier_delay_total_min,
    sum(coalesce(weather_delay_min, 0)) AS weather_delay_total_min,
    sum(coalesce(nas_delay_min, 0)) AS nas_delay_total_min,
    sum(coalesce(security_delay_min, 0)) AS security_delay_total_min,
    sum(coalesce(late_aircraft_min, 0)) AS late_aircraft_total_min,

    current_timestamp AS processed_dttm

FROM unioned u
LEFT JOIN {{ ref('dim_airport') }} a
    ON u.origin_airport_dk = a.airport_dk

GROUP BY
    u.flight_dt,
    u.origin_airport_dk,
    a.airport_name,
    a.iso_region,
    a.municipality,
    u.carrier_code