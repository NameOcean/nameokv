//! Geospatial commands: points kept in a sorted set whose scores are
//! 52-bit interleaved geohashes, as the reference server stores them, so
//! the same data reads the same on both. The search (which geohash boxes
//! are scanned, and in what order), the distances and how numbers are
//! printed follow upstream's `geo.c`, `geohash.c` and
//! `geohash_helper.c`, so replies match it member for member.

use nameokv_protocol::Frame;

use super::{Args, delete, lookup, parse_f64, parse_i64, syntax_error};
use crate::db::{Keys, Value};
use crate::zset::{Bound, ZSet};

const STEP_MAX: u8 = 26;
const LAT_MIN: f64 = -85.05112878;
const LAT_MAX: f64 = 85.05112878;
const LONG_MIN: f64 = -180.0;
const LONG_MAX: f64 = 180.0;
const D_R: f64 = std::f64::consts::PI / 180.0;
const EARTH_RADIUS_IN_METERS: f64 = 6372797.560856;
const MERCATOR_MAX: f64 = 20037726.37;

#[derive(Clone, Copy, PartialEq, Default)]
struct Hash {
    bits: u64,
    step: u8,
}

impl Hash {
    fn is_zero(&self) -> bool {
        self.bits == 0 && self.step == 0
    }
}

#[derive(Clone, Copy)]
struct Span {
    min: f64,
    max: f64,
}

#[derive(Clone, Copy)]
struct Area {
    longitude: Span,
    latitude: Span,
}

const WGS84_LONG: Span = Span {
    min: LONG_MIN,
    max: LONG_MAX,
};
const WGS84_LAT: Span = Span {
    min: LAT_MIN,
    max: LAT_MAX,
};

/// Spreads the 32 bits of `v` to the even bits of the result.
fn spread(v: u32) -> u64 {
    let mut x = v as u64;
    x = (x | (x << 16)) & 0x0000_FFFF_0000_FFFF;
    x = (x | (x << 8)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x << 2)) & 0x3333_3333_3333_3333;
    (x | (x << 1)) & 0x5555_5555_5555_5555
}

/// The even bits of `v`, packed.
fn squash(v: u64) -> u64 {
    let mut x = v & 0x5555_5555_5555_5555;
    x = (x | (x >> 1)) & 0x3333_3333_3333_3333;
    x = (x | (x >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x >> 4)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x >> 8)) & 0x0000_FFFF_0000_FFFF;
    (x | (x >> 16)) & 0x0000_0000_FFFF_FFFF
}

/// `x` in the even bits, `y` in the odd ones.
fn interleave(x: u32, y: u32) -> u64 {
    spread(x) | (spread(y) << 1)
}

/// The even bits in the low half, the odd ones in the high half.
fn deinterleave(v: u64) -> u64 {
    squash(v) | (squash(v >> 1) << 32)
}

fn encode(long_range: Span, lat_range: Span, longitude: f64, latitude: f64, step: u8) -> Hash {
    if !(-180.0..=180.0).contains(&longitude) || !(LAT_MIN..=LAT_MAX).contains(&latitude) {
        return Hash { bits: 0, step };
    }
    if latitude < lat_range.min
        || latitude > lat_range.max
        || longitude < long_range.min
        || longitude > long_range.max
    {
        return Hash { bits: 0, step };
    }
    let mut lat_offset = (latitude - lat_range.min) / (lat_range.max - lat_range.min);
    let mut long_offset = (longitude - long_range.min) / (long_range.max - long_range.min);
    lat_offset *= (1u64 << step) as f64;
    long_offset *= (1u64 << step) as f64;
    Hash {
        bits: interleave(lat_offset as u32, long_offset as u32),
        step,
    }
}

/// `min + frac * scale`, as upstream's C compiles on this architecture:
/// clang and gcc fuse it into one FMA on aarch64 (default contraction),
/// while baseline x86-64 has no FMA. The last bits of a decoded latitude
/// differ between the two, so each build matches the reference server
/// built for the same machine.
#[inline]
fn scaled(min: f64, frac: f64, scale: f64) -> f64 {
    if cfg!(target_arch = "aarch64") {
        frac.mul_add(scale, min)
    } else {
        min + frac * scale
    }
}

fn decode(long_range: Span, lat_range: Span, hash: Hash) -> Area {
    let step = hash.step;
    let sep = deinterleave(hash.bits);
    let lat_scale = lat_range.max - lat_range.min;
    let long_scale = long_range.max - long_range.min;
    let ilato = sep as u32;
    let ilono = (sep >> 32) as u32;
    let div = (1u64 << step) as f64;
    Area {
        latitude: Span {
            min: scaled(lat_range.min, ilato as f64 / div, lat_scale),
            max: scaled(lat_range.min, ilato.wrapping_add(1) as f64 / div, lat_scale),
        },
        longitude: Span {
            min: scaled(long_range.min, ilono as f64 / div, long_scale),
            max: scaled(
                long_range.min,
                ilono.wrapping_add(1) as f64 / div,
                long_scale,
            ),
        },
    }
}

/// The center of `area`, kept inside the valid ranges.
fn area_center(area: &Area) -> (f64, f64) {
    let lon = ((area.longitude.min + area.longitude.max) / 2.0).clamp(LONG_MIN, LONG_MAX);
    let lat = ((area.latitude.min + area.latitude.max) / 2.0).clamp(LAT_MIN, LAT_MAX);
    (lon, lat)
}

/// The point a sorted-set score stands for.
fn decode_score(score: f64) -> (f64, f64) {
    let hash = Hash {
        bits: score as u64,
        step: STEP_MAX,
    };
    area_center(&decode(WGS84_LONG, WGS84_LAT, hash))
}

/// The score a point is stored with.
fn encode_score(longitude: f64, latitude: f64) -> f64 {
    let hash = encode(WGS84_LONG, WGS84_LAT, longitude, latitude, STEP_MAX);
    align52(hash) as f64
}

fn align52(hash: Hash) -> u64 {
    hash.bits << (52 - hash.step as u32 * 2)
}

fn move_x(hash: &mut Hash, d: i8) {
    if d == 0 {
        return;
    }
    let mut x = hash.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let y = hash.bits & 0x5555_5555_5555_5555;
    let zz = 0x5555_5555_5555_5555u64 >> (64 - hash.step as u32 * 2);
    if d > 0 {
        x = x.wrapping_add(zz + 1);
    } else {
        x |= zz;
        x = x.wrapping_sub(zz + 1);
    }
    x &= 0xaaaa_aaaa_aaaa_aaaau64 >> (64 - hash.step as u32 * 2);
    hash.bits = x | y;
}

fn move_y(hash: &mut Hash, d: i8) {
    if d == 0 {
        return;
    }
    let x = hash.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let mut y = hash.bits & 0x5555_5555_5555_5555;
    let zz = 0xaaaa_aaaa_aaaa_aaaau64 >> (64 - hash.step as u32 * 2);
    if d > 0 {
        y = y.wrapping_add(zz + 1);
    } else {
        y |= zz;
        y = y.wrapping_sub(zz + 1);
    }
    y &= 0x5555_5555_5555_5555u64 >> (64 - hash.step as u32 * 2);
    hash.bits = x | y;
}

/// The eight boxes around one.
struct Neighbors {
    north: Hash,
    south: Hash,
    east: Hash,
    west: Hash,
    north_east: Hash,
    north_west: Hash,
    south_east: Hash,
    south_west: Hash,
}

fn neighbors(hash: Hash) -> Neighbors {
    let at = |dx: i8, dy: i8| {
        let mut h = hash;
        move_x(&mut h, dx);
        move_y(&mut h, dy);
        h
    };
    Neighbors {
        east: at(1, 0),
        west: at(-1, 0),
        south: at(0, -1),
        north: at(0, 1),
        north_west: at(-1, 1),
        south_west: at(-1, -1),
        north_east: at(1, 1),
        south_east: at(1, -1),
    }
}

fn deg_rad(ang: f64) -> f64 {
    ang * D_R
}

fn rad_deg(ang: f64) -> f64 {
    ang / D_R
}

fn estimate_steps(mut range_meters: f64, lat: f64) -> u8 {
    if range_meters == 0.0 {
        return 26;
    }
    let mut step: i32 = 1;
    while range_meters < MERCATOR_MAX {
        range_meters *= 2.0;
        step += 1;
    }
    step -= 2;
    if !(-66.0..=66.0).contains(&lat) {
        step -= 1;
        if !(-80.0..=80.0).contains(&lat) {
            step -= 1;
        }
    }
    step.clamp(1, 26) as u8
}

#[derive(Clone, Copy)]
enum Kind {
    Radius(f64),
    /// Width and height.
    Box(f64, f64),
}

/// What to search: around a point, in the units' `conversion` to meters.
#[derive(Clone, Copy)]
struct Shape {
    lon: f64,
    lat: f64,
    kind: Kind,
    conversion: f64,
}

/// `[min lon, min lat, max lon, max lat]` around the shape.
fn bounding_box(shape: &Shape) -> [f64; 4] {
    let (height, width) = match shape.kind {
        Kind::Radius(r) => (shape.conversion * r, shape.conversion * r),
        Kind::Box(w, h) => (shape.conversion * (h / 2.0), shape.conversion * (w / 2.0)),
    };
    let (longitude, latitude) = (shape.lon, shape.lat);
    let lat_delta = rad_deg(height / EARTH_RADIUS_IN_METERS);
    let long_delta_top =
        rad_deg(width / EARTH_RADIUS_IN_METERS / deg_rad(latitude + lat_delta).cos());
    let long_delta_bottom =
        rad_deg(width / EARTH_RADIUS_IN_METERS / deg_rad(latitude - lat_delta).cos());
    let southern = latitude < 0.0;
    [
        if southern {
            longitude - long_delta_bottom
        } else {
            longitude - long_delta_top
        },
        latitude - lat_delta,
        if southern {
            longitude + long_delta_bottom
        } else {
            longitude + long_delta_top
        },
        latitude + lat_delta,
    ]
}

/// The box holding the center and the neighbors worth scanning, in
/// upstream's order (center, N, S, E, W, NE, NW, SE, SW); zero for those
/// left out.
fn search_boxes(shape: &Shape) -> [Hash; 9] {
    let [min_lon, min_lat, max_lon, max_lat] = bounding_box(shape);
    let radius_meters = match shape.kind {
        Kind::Radius(r) => r,
        Kind::Box(w, h) => ((w / 2.0) * (w / 2.0) + (h / 2.0) * (h / 2.0)).sqrt(),
    } * shape.conversion;
    let mut steps = estimate_steps(radius_meters, shape.lat);
    let mut hash = encode(WGS84_LONG, WGS84_LAT, shape.lon, shape.lat, steps);
    let mut n = neighbors(hash);
    let mut area = decode(WGS84_LONG, WGS84_LAT, hash);

    // A step too coarse at the edges of the search area: one smaller.
    let decrease = {
        let north = decode(WGS84_LONG, WGS84_LAT, n.north);
        let south = decode(WGS84_LONG, WGS84_LAT, n.south);
        let east = decode(WGS84_LONG, WGS84_LAT, n.east);
        let west = decode(WGS84_LONG, WGS84_LAT, n.west);
        north.latitude.max < max_lat
            || south.latitude.min > min_lat
            || east.longitude.max < max_lon
            || west.longitude.min > min_lon
    };
    if steps > 1 && decrease {
        steps -= 1;
        hash = encode(WGS84_LONG, WGS84_LAT, shape.lon, shape.lat, steps);
        n = neighbors(hash);
        area = decode(WGS84_LONG, WGS84_LAT, hash);
    }

    // Leave out the boxes that can't hold anything.
    if steps >= 2 {
        let zero = Hash::default();
        if area.latitude.min < min_lat {
            (n.south, n.south_west, n.south_east) = (zero, zero, zero);
        }
        if area.latitude.max > max_lat {
            (n.north, n.north_east, n.north_west) = (zero, zero, zero);
        }
        if area.longitude.min < min_lon {
            (n.west, n.south_west, n.north_west) = (zero, zero, zero);
        }
        if area.longitude.max > max_lon {
            (n.east, n.south_east, n.north_east) = (zero, zero, zero);
        }
    }
    [
        hash,
        n.north,
        n.south,
        n.east,
        n.west,
        n.north_east,
        n.north_west,
        n.south_east,
        n.south_west,
    ]
}

fn lat_distance(lat1d: f64, lat2d: f64) -> f64 {
    EARTH_RADIUS_IN_METERS * (deg_rad(lat2d) - deg_rad(lat1d)).abs()
}

/// Great-circle distance in meters (haversine).
fn distance(lon1d: f64, lat1d: f64, lon2d: f64, lat2d: f64) -> f64 {
    let lon1r = deg_rad(lon1d);
    let lon2r = deg_rad(lon2d);
    let v = ((lon2r - lon1r) / 2.0).sin();
    if v == 0.0 {
        return lat_distance(lat1d, lat2d);
    }
    let lat1r = deg_rad(lat1d);
    let lat2r = deg_rad(lat2d);
    let u = ((lat2r - lat1r) / 2.0).sin();
    let a = u * u + lat1r.cos() * lat2r.cos() * v * v;
    2.0 * EARTH_RADIUS_IN_METERS * a.sqrt().asin()
}

/// The distance from the shape's center to the point, if the point is
/// inside it.
fn within(shape: &Shape, lon: f64, lat: f64) -> Option<f64> {
    match shape.kind {
        Kind::Radius(r) => {
            let d = distance(shape.lon, shape.lat, lon, lat);
            (d <= r * shape.conversion).then_some(d)
        }
        Kind::Box(w, h) => {
            let (width_m, height_m) = (w * shape.conversion, h * shape.conversion);
            if lat_distance(lat, shape.lat) > height_m / 2.0 {
                return None;
            }
            if distance(lon, lat, shape.lon, lat) > width_m / 2.0 {
                return None;
            }
            Some(distance(shape.lon, shape.lat, lon, lat))
        }
    }
}

struct Point {
    member: Vec<u8>,
    score: f64,
    lon: f64,
    lat: f64,
    dist: f64,
}

/// The members inside `shape`, box by box as upstream finds them; stops
/// at `limit` (0: none).
fn search(z: &ZSet, shape: &Shape, limit: usize) -> Vec<Point> {
    let boxes = search_boxes(shape);
    let mut found = Vec::new();
    let mut last: Option<usize> = None;
    for (i, b) in boxes.iter().enumerate() {
        if b.is_zero() {
            continue;
        }
        // Huge radii make neighbors repeat; skip one equal to the last
        // box scanned (upstream never compares with the center box).
        if let Some(l) = last.filter(|&l| l > 0) {
            if boxes[l] == *b {
                continue;
            }
        }
        if limit > 0 && found.len() >= limit {
            break;
        }
        let min = align52(*b);
        let max = align52(Hash {
            bits: b.bits + 1,
            step: b.step,
        });
        let range = z.range_by_score(
            Bound {
                value: min as f64,
                exclusive: false,
            },
            Bound {
                value: max as f64,
                exclusive: true,
            },
        );
        for (member, score) in range {
            let (lon, lat) = decode_score(score);
            if let Some(dist) = within(shape, lon, lat) {
                found.push(Point {
                    member: member.to_vec(),
                    score,
                    lon,
                    lat,
                    dist,
                });
                if limit > 0 && found.len() >= limit {
                    break;
                }
            }
        }
        last = Some(i);
    }
    found
}

/// A double as upstream reads arguments (`getDoubleFromObject`): the whole
/// text, no spaces, not NaN, no overflow to infinity or underflow to 0.
fn parse_double(raw: &[u8]) -> Option<f64> {
    let v = parse_f64(raw)?;
    let text = raw.to_ascii_lowercase();
    if v.is_infinite() && !text.windows(3).any(|w| w == b"inf") {
        return None;
    }
    if v == 0.0 {
        let mantissa = text.split(|&c| c == b'e').next().unwrap_or_default();
        if mantissa.iter().any(|c| (b'1'..=b'9').contains(c)) {
            return None;
        }
    }
    Some(v)
}

fn not_float(what: Option<&str>) -> Frame {
    match what {
        Some(msg) => Frame::error(format!("ERR {msg}")),
        None => Frame::error("ERR value is not a valid float"),
    }
}

/// `longitude latitude`, in range.
fn lon_lat(a: &[Vec<u8>]) -> Result<(f64, f64), Frame> {
    let lon = parse_double(&a[0]).ok_or_else(|| not_float(None))?;
    let lat = parse_double(&a[1]).ok_or_else(|| not_float(None))?;
    if !(LONG_MIN..=LONG_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
        return Err(Frame::error(format!(
            "ERR invalid longitude,latitude pair {lon:.6},{lat:.6}"
        )));
    }
    Ok((lon, lat))
}

/// A unit's size in meters.
fn unit(raw: &[u8]) -> Result<f64, Frame> {
    match raw.to_ascii_lowercase().as_slice() {
        b"m" => Ok(1.0),
        b"km" => Ok(1000.0),
        b"ft" => Ok(0.3048),
        b"mi" => Ok(1609.34),
        _ => Err(Frame::error(
            "ERR unsupported unit provided. please use M, KM, FT, MI",
        )),
    }
}

/// `radius unit`: the radius and the unit's size.
fn radius(a: &[Vec<u8>]) -> Result<(f64, f64), Frame> {
    let r = parse_double(&a[0]).ok_or_else(|| not_float(Some("need numeric radius")))?;
    if r < 0.0 {
        return Err(Frame::error("ERR radius cannot be negative"));
    }
    Ok((r, unit(&a[1])?))
}

/// `width height unit`.
fn box_size(a: &[Vec<u8>]) -> Result<(f64, f64, f64), Frame> {
    let w = parse_double(&a[0]).ok_or_else(|| not_float(Some("need numeric width")))?;
    let h = parse_double(&a[1]).ok_or_else(|| not_float(Some("need numeric height")))?;
    if h < 0.0 || w < 0.0 {
        return Err(Frame::error("ERR height or width cannot be negative"));
    }
    Ok((w, h, unit(&a[2])?))
}

/// A coordinate: a double, as upstream replies one.
fn coordinate(v: f64) -> Frame {
    Frame::Double(v)
}

/// A distance as upstream prints one: four decimals, the value scaled and
/// rounded to the nearest (ties to even), as `llrint` does.
fn distance_text(d: f64) -> Frame {
    if d == 0.0 {
        return Frame::Bulk(b"0.0000".to_vec());
    }
    let scaled = (d * 10000.0).round_ties_even() as i64;
    let sign = if scaled < 0 { "-" } else { "" };
    let v = scaled.unsigned_abs();
    Frame::Bulk(format!("{sign}{}.{:04}", v / 10000, v % 10000).into_bytes())
}

fn zset<'a>(s: &'a mut dyn Keys, key: &[u8]) -> Result<Option<&'a mut ZSet>, Frame> {
    lookup(s, key, Value::as_zset_mut)
}

/// `GEOADD key [NX | XX] [CH] longitude latitude member ...`: a `ZADD` of
/// the points' geohashes.
pub(super) fn geoadd(s: &mut dyn Keys, a: &Args) -> Frame {
    let mut i = 2;
    let (mut nx, mut xx) = (false, false);
    while i < a.len() {
        match a[i].to_ascii_uppercase().as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"CH" => {}
            _ => break,
        }
        i += 1;
    }
    if (a.len() - i) % 3 != 0 || (nx && xx) {
        return syntax_error();
    }
    let mut zadd: Vec<Vec<u8>> = vec![b"ZADD".to_vec()];
    zadd.extend(a[1..i].iter().cloned());
    for point in a[i..].chunks_exact(3) {
        let (lon, lat) = tri!(lon_lat(&point[..2]));
        zadd.push((encode_score(lon, lat) as u64).to_string().into_bytes());
        zadd.push(point[2].clone());
    }
    super::zset::zadd(s, &zadd)
}

/// `GEOPOS key member ...`
pub(super) fn geopos(s: &mut dyn Keys, a: &Args) -> Frame {
    let z = tri!(zset(s, &a[1]));
    Frame::Array(
        a[2..]
            .iter()
            .map(|m| match z.as_ref().and_then(|z| z.score(m)) {
                Some(score) => {
                    let (lon, lat) = decode_score(score);
                    Frame::Array(vec![coordinate(lon), coordinate(lat)])
                }
                None => Frame::NullArray,
            })
            .collect(),
    )
}

/// `GEODIST key member1 member2 [M | KM | FT | MI]`
pub(super) fn geodist(s: &mut dyn Keys, a: &Args) -> Frame {
    let to_meter = match a.len() {
        5 => tri!(unit(&a[4])),
        n if n > 5 => return syntax_error(),
        _ => 1.0,
    };
    let Some(z) = tri!(zset(s, &a[1])) else {
        return Frame::Null;
    };
    let (Some(s1), Some(s2)) = (z.score(&a[2]), z.score(&a[3])) else {
        return Frame::Null;
    };
    let (lon1, lat1) = decode_score(s1);
    let (lon2, lat2) = decode_score(s2);
    distance_text(distance(lon1, lat1, lon2, lat2) / to_meter)
}

/// `GEOHASH key member ...`: standard 11-character geohashes.
pub(super) fn geohash(s: &mut dyn Keys, a: &Args) -> Frame {
    const ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let z = tri!(zset(s, &a[1]));
    Frame::Array(
        a[2..]
            .iter()
            .map(|m| match z.as_ref().and_then(|z| z.score(m)) {
                Some(score) => {
                    let (lon, lat) = decode_score(score);
                    // Re-encoded with the standard latitude range.
                    let full = Span {
                        min: -90.0,
                        max: 90.0,
                    };
                    let hash = encode(WGS84_LONG, full, lon, lat, 26);
                    let text: Vec<u8> = (0..11)
                        .map(|i| {
                            let idx = if i == 10 {
                                0
                            } else {
                                (hash.bits >> (52 - (i + 1) * 5)) & 0x1f
                            };
                            ALPHABET[idx as usize]
                        })
                        .collect();
                    Frame::Bulk(text)
                }
                None => Frame::Null,
            })
            .collect(),
    )
}

/// Which search command runs.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Query {
    /// `GEORADIUS[_RO] key longitude latitude radius unit ...`
    Radius { read_only: bool },
    /// `GEORADIUSBYMEMBER[_RO] key member radius unit ...`
    ByMember { read_only: bool },
    /// `GEOSEARCH key ...`
    Search,
    /// `GEOSEARCHSTORE destination source ...`
    SearchStore,
}

#[derive(Clone, Copy, PartialEq)]
enum Order {
    None,
    Asc,
    Desc,
}

/// The GEORADIUS family, GEOSEARCH and GEOSEARCHSTORE.
pub(super) fn search_command(s: &mut dyn Keys, a: &Args, kind: Query) -> Frame {
    // Every key it reads counts as a read, also when it stores.
    let flags = crate::stats::flags();
    crate::stats::count_reads(true);
    let reply = run_search(s, a, kind);
    crate::stats::set_flags(flags);
    reply
}

fn run_search(s: &mut dyn Keys, a: &Args, kind: Query) -> Frame {
    let src = if kind == Query::SearchStore {
        &a[2]
    } else {
        &a[1]
    };
    let found = tri!(zset(s, src)).is_some();
    let mut center: Option<(f64, f64)> = None;
    let mut size: Option<(Kind, f64)> = None;
    let mut store: Option<&[u8]> = None;
    let mut store_dist = false;
    let base = match kind {
        Query::Radius { .. } => {
            center = Some(tri!(lon_lat(&a[2..4])));
            let (r, conv) = tri!(radius(&a[4..6]));
            size = Some((Kind::Radius(r), conv));
            6
        }
        Query::ByMember { .. } if !found => 5,
        Query::ByMember { .. } => {
            let z = tri!(zset(s, src)).expect("found");
            let Some(score) = z.score(&a[2]) else {
                return Frame::error("ERR could not decode requested zset member");
            };
            center = Some(decode_score(score));
            let (r, conv) = tri!(radius(&a[3..5]));
            size = Some((Kind::Radius(r), conv));
            5
        }
        Query::Search => 2,
        Query::SearchStore => {
            store = Some(&a[1]);
            3
        }
    };
    let no_store = matches!(
        kind,
        Query::Radius { read_only: true } | Query::ByMember { read_only: true }
    );
    let geosearch = matches!(kind, Query::Search | Query::SearchStore);
    let (mut withdist, mut withhash, mut withcoord, mut any) = (false, false, false, false);
    let (mut from_member, mut from_loc, mut by_radius, mut by_box) = (false, false, false, false);
    let mut order = Order::None;
    let mut count: i64 = 0;
    let rest = &a[base.min(a.len())..];
    let mut i = 0;
    while i < rest.len() {
        let left = rest.len() - i - 1;
        let arg = rest[i].to_ascii_uppercase();
        match arg.as_slice() {
            b"WITHDIST" => withdist = true,
            b"WITHHASH" => withhash = true,
            b"WITHCOORD" => withcoord = true,
            b"ANY" => any = true,
            b"ASC" => order = Order::Asc,
            b"DESC" => order = Order::Desc,
            b"COUNT" if left >= 1 => {
                let Some(n) = parse_i64(&rest[i + 1]) else {
                    return super::not_integer();
                };
                if n <= 0 {
                    return Frame::error("ERR COUNT must be > 0");
                }
                count = n;
                i += 1;
            }
            b"STORE" | b"STOREDIST" if left >= 1 && !no_store && !geosearch => {
                store = Some(&rest[i + 1]);
                store_dist = arg == b"STOREDIST";
                i += 1;
            }
            b"STOREDIST" if kind == Query::SearchStore => store_dist = true,
            b"FROMMEMBER" if left >= 1 && geosearch && !from_loc => {
                if found {
                    let z = tri!(zset(s, src)).expect("found");
                    let Some(score) = z.score(&rest[i + 1]) else {
                        return Frame::error("ERR could not decode requested zset member");
                    };
                    center = Some(decode_score(score));
                }
                from_member = true;
                i += 1;
            }
            b"FROMLONLAT" if left >= 2 && geosearch && !from_member => {
                center = Some(tri!(lon_lat(&rest[i + 1..i + 3])));
                from_loc = true;
                i += 2;
            }
            b"BYRADIUS" if left >= 2 && geosearch && !by_box => {
                let (r, conv) = tri!(radius(&rest[i + 1..i + 3]));
                size = Some((Kind::Radius(r), conv));
                by_radius = true;
                i += 2;
            }
            b"BYBOX" if left >= 3 && geosearch && !by_radius => {
                let (w, h, conv) = tri!(box_size(&rest[i + 1..i + 4]));
                size = Some((Kind::Box(w, h), conv));
                by_box = true;
                i += 3;
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    if store.is_some() && (withdist || withhash || withcoord) {
        let what = if kind == Query::SearchStore {
            "GEOSEARCHSTORE"
        } else {
            "STORE option in GEORADIUS"
        };
        return Frame::error(format!(
            "ERR {what} is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
        ));
    }
    let name = String::from_utf8_lossy(&a[0]).into_owned();
    if geosearch && !(from_member || from_loc) {
        return Frame::error(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {name}"
        ));
    }
    if geosearch && !(by_radius || by_box) {
        return Frame::error(format!(
            "ERR exactly one of BYRADIUS and BYBOX can be specified for {name}"
        ));
    }
    if any && count == 0 {
        return Frame::error("ERR the ANY argument requires COUNT argument");
    }
    if !found {
        return match store {
            Some(dest) => {
                delete(s, dest);
                Frame::Integer(0)
            }
            None => Frame::Array(vec![]),
        };
    }
    // COUNT means the nearest ones, unless ANY.
    if count != 0 && order == Order::None && !any {
        order = Order::Asc;
    }
    let ((lon, lat), (shape_kind, conversion)) =
        (center.expect("center parsed"), size.expect("size parsed"));
    let shape = Shape {
        lon,
        lat,
        kind: shape_kind,
        conversion,
    };
    let z = tri!(zset(s, src)).expect("found");
    let limit = if any { count as usize } else { 0 };
    let mut points = search(z, &shape, limit);
    if points.is_empty() && store.is_none() {
        return Frame::Array(vec![]);
    }
    match order {
        Order::Asc => points.sort_by(|p, q| p.dist.total_cmp(&q.dist)),
        Order::Desc => points.sort_by(|p, q| q.dist.total_cmp(&p.dist)),
        Order::None => {}
    }
    if count > 0 {
        points.truncate(count as usize);
    }
    for p in &mut points {
        p.dist /= conversion;
    }
    if let Some(dest) = store {
        let event = if geosearch {
            "geosearchstore"
        } else {
            "georadiusstore"
        };
        let items = points
            .into_iter()
            .map(|p| (p.member, if store_dist { p.dist } else { p.score }));
        return super::zset::store_zset(s, dest, items, event);
    }
    let options = withdist as usize + withcoord as usize + withhash as usize;
    Frame::Array(
        points
            .into_iter()
            .map(|p| {
                if options == 0 {
                    return Frame::Bulk(p.member);
                }
                let mut item = vec![Frame::Bulk(p.member)];
                if withdist {
                    item.push(distance_text(p.dist));
                }
                if withhash {
                    item.push(Frame::Integer(p.score as i64));
                }
                if withcoord {
                    item.push(Frame::Array(vec![coordinate(p.lon), coordinate(p.lat)]));
                }
                Frame::Array(item)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleave_round_trips() {
        for (x, y) in [
            (0u32, 0u32),
            (1, 2),
            (0xdead_beef, 0x1234_5678),
            (u32::MAX, 7),
        ] {
            let v = deinterleave(interleave(x, y));
            assert_eq!((v as u32, (v >> 32) as u32), (x, y));
        }
    }

    #[test]
    fn known_scores_and_positions() {
        // GEOADD Sicily 13.361389 38.115556 Palermo stores this score in
        // the reference server.
        assert_eq!(encode_score(13.361389, 38.115556), 3479099956230698.0);
        let (lon, lat) = decode_score(3479099956230698.0);
        assert_eq!(nameokv_protocol::format_double(lon), "13.361389338970184");
        assert_eq!(nameokv_protocol::format_double(lat), "38.1155563954963");
        assert_eq!(
            distance_text(166274.1516),
            Frame::Bulk(b"166274.1516".to_vec())
        );
    }
}
