/// Redis-compatible Geospatial math (52-bit Geohash + Haversine distance).

pub const MIN_LAT: f64 = -85.05112878;
pub const MAX_LAT: f64 = 85.05112878;
pub const MIN_LON: f64 = -180.0;
pub const MAX_LON: f64 = 180.0;
pub const EARTH_RADIUS_M: f64 = 6_372_797.560_856;
const STEP_BITS: u32 = 26;
const STEP_SCALE: f64 = (1u64 << STEP_BITS) as f64;

/// Validate longitude/latitude against Redis Web Mercator limits.
pub fn validate_coords(lon: f64, lat: f64) -> Result<(), String> {
    if !lon.is_finite()
        || !lat.is_finite()
        || !(MIN_LON..=MAX_LON).contains(&lon)
        || !(MIN_LAT..=MAX_LAT).contains(&lat)
    {
        return Err(format!("ERR invalid longitude,latitude pair {lon},{lat}"));
    }
    Ok(())
}

/// Spread the low 26 bits of `v` into even bit positions (0, 2, 4, ...).
fn spread_int32_to_int64(v: u32) -> u64 {
    let mut x = v as u64;
    x = (x | (x << 16)) & 0x0000_FFFF_0000_FFFF;
    x = (x | (x << 8)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x << 2)) & 0x3333_3333_3333_3333;
    x = (x | (x << 1)) & 0x5555_5555_5555_5555;
    x
}

/// Compact even bit positions (0, 2, 4, ...) back into a contiguous 32-bit integer.
fn compact_int64_to_int32(mut x: u64) -> u32 {
    x &= 0x5555_5555_5555_5555;
    x = (x | (x >> 1)) & 0x3333_3333_3333_3333;
    x = (x | (x >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x >> 4)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x >> 8)) & 0x0000_FFFF_0000_FFFF;
    x = (x | (x >> 16)) & 0x0000_0000_FFFF_FFFF;
    x as u32
}

/// Encode `(lon, lat)` into a 52-bit Redis Geohash score.
pub fn encode_geohash(lon: f64, lat: f64) -> u64 {
    let lat_offset = (lat - MIN_LAT) / (MAX_LAT - MIN_LAT);
    let lon_offset = (lon - MIN_LON) / (MAX_LON - MIN_LON);

    let lat_int = (lat_offset * STEP_SCALE).clamp(0.0, STEP_SCALE - 1.0) as u32;
    let lon_int = (lon_offset * STEP_SCALE).clamp(0.0, STEP_SCALE - 1.0) as u32;

    // Redis interleaves latitude in even bits and longitude in odd bits.
    spread_int32_to_int64(lat_int) | (spread_int32_to_int64(lon_int) << 1)
}

/// Decode a 52-bit Redis Geohash score back to `(lon, lat)` at the cell center.
pub fn decode_geohash(hash: u64) -> (f64, f64) {
    let lat_int = compact_int64_to_int32(hash) as f64;
    let lon_int = compact_int64_to_int32(hash >> 1) as f64;

    let lat_min = MIN_LAT + lat_int * (MAX_LAT - MIN_LAT) / STEP_SCALE;
    let lat_max = MIN_LAT + (lat_int + 1.0) * (MAX_LAT - MIN_LAT) / STEP_SCALE;
    let lon_min = MIN_LON + lon_int * (MAX_LON - MIN_LON) / STEP_SCALE;
    let lon_max = MIN_LON + (lon_int + 1.0) * (MAX_LON - MIN_LON) / STEP_SCALE;

    ((lon_min + lon_max) / 2.0, (lat_min + lat_max) / 2.0)
}

/// Compute great-circle Haversine distance in meters using Redis's Earth radius.
pub fn haversine_meters(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let lat1_r = lat1.to_radians();
    let lat2_r = lat2.to_radians();
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();

    let a = (dlat / 2.0).sin().powi(2)
        + lat1_r.cos() * lat2_r.cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().asin();
    EARTH_RADIUS_M * c
}

/// Convert a unit token (`m`, `km`, `ft`, `mi`) into meters-per-unit multiplier.
pub fn unit_to_meters(unit: &[u8]) -> Result<f64, String> {
    match unit.to_ascii_lowercase().as_slice() {
        b"m" => Ok(1.0),
        b"km" => Ok(1000.0),
        b"ft" => Ok(0.3048),
        b"mi" => Ok(1609.34),
        _ => Err("ERR unsupported unit provided. please use M, KM, FT, MI".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geohash_matches_redis_reference_vectors() {
        // Paris Eiffel Tower reference vector used by CodeCrafters Redis tests
        let hash = encode_geohash(2.2944692, 48.8584625);
        assert_eq!(hash, 3_663_832_614_298_053);

        let (lon, lat) = decode_geohash(hash);
        assert!((lon - 2.2944692).abs() < 1e-5);
        assert!((lat - 48.8584625).abs() < 1e-5);
    }

    #[test]
    fn haversine_distance_is_accurate() {
        // Munich to Paris is ~684 km
        let d = haversine_meters(11.5030378, 48.164271, 2.2944692, 48.8584625);
        assert!((d - 684_000.0).abs() < 5_000.0);
    }
}
