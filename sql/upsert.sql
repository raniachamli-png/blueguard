INSERT INTO marsh_measurements (
    datetime_utc, site, lat, lon, depth, salinity, temperature,
    doconc, dosat, ph, chla, turbidity, tair, rhumid, patm, wspd
)
VALUES (
    :datetime_utc, :site, :lat, :lon, :depth, :salinity, :temperature,
    :doconc, :dosat, :ph, :chla, :turbidity, :tair, :rhumid, :patm, :wspd
)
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
WHERE ROW(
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
) IS DISTINCT FROM ROW(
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
