SELECT
    upper(nullif(iata_code, '')) AS airport_dk,
    nullif(ident, '') AS icao_code,
    nullif(type, '') AS airport_type,
    nullif(name, '') AS airport_name,
    nullif(iso_country, '') AS iso_country,
    nullif(iso_region, '') AS iso_region,
    nullif(municipality, '') AS municipality,
    nullif(timezone_name, '') AS timezone_name,
    nullif(latitude_deg, '')::numeric AS latitude_deg,
    nullif(longitude_deg, '')::numeric AS longitude_deg,
    nullif(elevation_ft, '')::numeric AS elevation_ft,
    loaded_at
FROM {{ source('raw', 'airports_raw') }}
WHERE nullif(iata_code, '') IS NOT NULL