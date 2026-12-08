INSERT INTO marsh_measurements (
    datetime_utc, site, lat, lon, depth, salinity, temperature,
    doconc, dosat, ph, chla, turbidity, tair, rhumid, patm, wspd
)
SELECT
    datetime_utc::timestamptz,
    site,
    lat::numeric,
    lon::numeric,
    NULLIF(depth, '')::numeric,
    NULLIF(salinity, '')::numeric,
    NULLIF(temperature, '')::numeric,
    NULLIF(doconc, '')::numeric,
    NULLIF(dosat, '')::numeric,
    NULLIF(ph, '')::numeric,
    NULLIF(chla, '')::numeric,
    NULLIF(turbidity, '')::numeric,
    tair::numeric,
    rhumid::numeric,
    patm::numeric,
    wspd::numeric
FROM marsh_measurements_raw
WHERE datetime_utc::timestamptz >= :partition_start
  AND datetime_utc::timestamptz < :partition_end
ON CONFLICT (datetime_utc, site) DO UPDATE SET
    lat = EXCLUDED.lat,
    lon = EXCLUDED.lon,
    depth = EXCLUDED.depth,
    salinity = EXCLUDED.salinity,
    temperature = EXCLUDED.temperature,
    doconc = EXCLUDED.doconc,
    dosat = EXCLUDED.dosat,
    ph = EXCLUDED.ph,
    chla = EXCLUDED.chla,
    turbidity = EXCLUDED.turbidity,
    tair = EXCLUDED.tair,
    rhumid = EXCLUDED.rhumid,
    patm = EXCLUDED.patm,
    wspd = EXCLUDED.wspd,
    updated_at = now()
WHERE (
    marsh_measurements.lat,
    marsh_measurements.lon,
    marsh_measurements.depth,
    marsh_measurements.salinity,
    marsh_measurements.temperature,
    marsh_measurements.doconc,
    marsh_measurements.dosat,
    marsh_measurements.ph,
    marsh_measurements.chla,
    marsh_measurements.turbidity,
    marsh_measurements.tair,
    marsh_measurements.rhumid,
    marsh_measurements.patm,
    marsh_measurements.wspd
) IS DISTINCT FROM (
    EXCLUDED.lat,
    EXCLUDED.lon,
    EXCLUDED.depth,
    EXCLUDED.salinity,
    EXCLUDED.temperature,
    EXCLUDED.doconc,
    EXCLUDED.dosat,
    EXCLUDED.ph,
    EXCLUDED.chla,
    EXCLUDED.turbidity,
    EXCLUDED.tair,
    EXCLUDED.rhumid,
    EXCLUDED.patm,
    EXCLUDED.wspd
);
