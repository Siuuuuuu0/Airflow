SELECT
    load_dt,
    source_key,

    nullif(flight_dt, '')::date AS flight_dt,
    upper(nullif(carrier_code, '')) AS carrier_code,
    upper(nullif(tail_num, '')) AS tail_num,
    nullif(carrier_flight_number, '') AS carrier_flight_num,

    upper(nullif(origin_code, '')) AS origin_airport_dk,
    nullif(origin_city_name, '') AS origin_city_name,

    upper(nullif(dest_code, '')) AS dest_airport_dk,
    nullif(dest_city_name, '') AS dest_city_name,

    nullif(scheduled_dep_tm, '') AS scheduled_dep_tm,
    nullif(scheduled_arr_tm, '') AS scheduled_arr_tm,

    nullif(dep_delay_min, '')::numeric AS dep_delay_min,
    nullif(arr_delay_min, '')::numeric AS arr_delay_min,

    CASE
        WHEN nullif(cancelled, '')::numeric = 1 THEN true
        WHEN nullif(cancelled, '')::numeric = 0 THEN false
        ELSE NULL
    END AS is_cancelled,

    upper(nullif(cancellation_code, '')) AS cancellation_code,

    nullif(distance, '')::numeric AS distance,

    nullif(carrier_delay_min, '')::numeric AS carrier_delay_min,
    nullif(weather_delay_min, '')::numeric AS weather_delay_min,
    nullif(nas_delay_min, '')::numeric AS nas_delay_min,
    nullif(security_delay_min, '')::numeric AS security_delay_min,
    nullif(late_aircraft_min, '')::numeric AS late_aircraft_min,

    loaded_at
FROM {{ source('raw', 'flights_raw') }}
WHERE nullif(flight_dt, '') IS NOT NULL
  AND nullif(carrier_flight_number, '') IS NOT NULL
  AND nullif(origin_code, '') IS NOT NULL