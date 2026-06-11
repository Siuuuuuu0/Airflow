SELECT
    airport_dk,
    icao_code,
    airport_type,
    airport_name,
    iso_country,
    iso_region,
    municipality,
    timezone_name,
    latitude_deg,
    longitude_deg,
    elevation_ft,
    current_timestamp AS processed_dttm
FROM {{ ref('stg_airports') }}
WHERE airport_dk IS NOT NULL