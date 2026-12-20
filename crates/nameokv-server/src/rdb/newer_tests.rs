//! Files and `DUMP` payloads of Redis 7.4-8.12 (RDB 12-17) and Valkey 9
//! (RDB 80, 81). The Redis 8.6 ones in `fixtures/` were saved by Redis
//! 8.6.2; the others are built here byte by byte after the upstream
//! loaders (`rdbLoadObject` and `rdbLoadRioInternal` of Redis 8.12.2,
//! Valkey 9.0.9 and 9.2.2).

use super::decode::{MODULE_CHARS, meta_class_name, module_name};
use super::*;
use crate::db::{Entry, Keyspace, Value};
use crate::dict::Dict;
use crate::stream::StreamId;

fn len(out: &mut Vec<u8>, n: u64) {
    match n {
        0..64 => out.push(n as u8),
        64..16384 => out.extend([0x40 | (n >> 8) as u8, n as u8]),
        _ => {
            out.push(0x80);
            out.extend((n as u32).to_be_bytes());
        }
    }
}

fn s(out: &mut Vec<u8>, bytes: &[u8]) {
    len(out, bytes.len() as u64);
    out.extend(bytes);
}

fn lp(items: &[&[u8]]) -> Vec<u8> {
    packed::encode_listpack(items.iter().copied())
}

/// A file: magic, the body, EOF and its checksum.
fn file(magic: &[u8], body: &[u8]) -> Vec<u8> {
    let mut f = magic.to_vec();
    f.extend(body);
    f.push(OP_EOF);
    let crc = crc64::update(0, &f);
    f.extend(crc.to_le_bytes());
    f
}

/// A `DUMP` payload: the value, the version, the checksum.
fn payload(body: &[u8], version: u16) -> Vec<u8> {
    let mut p = body.to_vec();
    p.extend(version.to_le_bytes());
    let crc = crc64::update(0, &p);
    p.extend(crc.to_le_bytes());
    p
}

fn unsupported(bytes: &[u8]) -> String {
    match read(bytes, 16) {
        Err(RdbError::Unsupported(what)) => what,
        Err(other) => panic!("not refused as unsupported: {other}"),
        Ok(_) => panic!("loaded"),
    }
}

fn hash(ks: &mut Keyspace, key: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    match &ks.db(0).get(key.as_bytes()).expect(key).value {
        Value::Hash(h) => {
            let mut v: Vec<_> = h.iter().map(|(f, v)| (f.to_vec(), v.to_vec())).collect();
            v.sort();
            v
        }
        other => panic!("{key}: {other:?}"),
    }
}

fn set(ks: &mut Keyspace, key: &str) -> Vec<Vec<u8>> {
    match &ks.db(0).get(key.as_bytes()).expect(key).value {
        Value::Set(m) => {
            let mut v: Vec<_> = m.iter().map(|m| m.to_vec()).collect();
            v.sort();
            v
        }
        other => panic!("{key}: {other:?}"),
    }
}

fn kv(pairs: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    pairs
        .iter()
        .map(|(f, v)| (f.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

#[test]
fn loads_a_redis_8_6_file() {
    let (mut ks, stats) = read(include_bytes!("fixtures/redis-8.6.rdb"), 16).unwrap();
    assert_eq!(stats.version, 13);
    assert_eq!(stats.keys, 9);
    // One field each of a type 25 (listpack) and a type 24 (table) hash had
    // a TTL that has passed since.
    assert_eq!(stats.expired_fields, 2);
    assert_eq!(hash(&mut ks, "hfe-lp"), kv(&[("keep", "1")]));
    assert_eq!(hash(&mut ks, "hfe-ht"), kv(&[("keep", "1")]));
    assert_eq!(hash(&mut ks, "hash"), kv(&[("f", "v")]));
    assert!(ks.db(0).get(b"ttl").unwrap().expires_at().is_some());

    // The stream is type 26 (Redis 8.6): its IDMP state is dropped.
    let Value::Stream(st) = &ks.db(0).get(b"stream").unwrap().value else {
        panic!("stream")
    };
    check_fixture_stream(st);
}

fn check_fixture_stream(st: &crate::stream::Stream) {
    let ids: Vec<_> = st.entries.keys().map(|id| id.ms).collect();
    assert_eq!(ids, [1, 3, 4, 5]);
    assert_eq!(st.last_id, StreamId::new(5, 0));
    assert_eq!(st.max_deleted, StreamId::new(2, 0));
    assert_eq!(st.entries_added, 5);
    let g = &st.groups[&b"g".to_vec()];
    assert_eq!(g.last_id, StreamId::new(4, 0));
    let owners: Vec<_> = g
        .pending
        .iter()
        .map(|(id, p)| (id.ms, String::from_utf8_lossy(&p.consumer).into_owned()))
        .collect();
    assert_eq!(
        owners,
        [(1, "alice".into()), (3, "alice".into()), (4, "bob".into())]
    );
    let names: Vec<_> = g.consumers.keys().map(|n| n.as_slice()).collect();
    assert_eq!(names, [&b"alice"[..], b"bob", b"carol"]);
}

#[test]
fn restores_redis_8_6_dumps() {
    let Value::Stream(st) = restore(include_bytes!("fixtures/redis-8.6-stream.dump")).unwrap()
    else {
        panic!("stream")
    };
    check_fixture_stream(&st);
    let Value::Hash(h) = restore(include_bytes!("fixtures/redis-8.6-hfe-ht.dump")).unwrap() else {
        panic!("hash")
    };
    assert_eq!(h.len(), 1);
    assert_eq!(h.get(b"keep"), Some(&b"1"[..]));
}

#[test]
fn loads_live_field_ttls() {
    let (mut ks, _) = read(include_bytes!("fixtures/redis-8.6-field-ttl.rdb"), 16).unwrap();
    match &ks.db(0).get(b"sessions").expect("sessions").value {
        Value::Hash(h) => assert!(h.ttl_count() > 0, "{h:?}"),
        other => panic!("{other:?}"),
    }

    // A listpack hash with a TTL in 2100, as a DUMP payload.
    let mut v = vec![TYPE_HASH_LISTPACK_EX];
    v.extend(4102444800000u64.to_le_bytes());
    s(
        &mut v,
        &lp(&[b"a", b"1", b"0", b"b", b"2", b"4102444800000"]),
    );
    let Value::Hash(h) = restore(&payload(&v, 12)).unwrap() else {
        panic!("hash")
    };
    assert_eq!((h.ttl(b"a"), h.ttl(b"b")), (None, Some(4102444800000)));
    // Our own DUMP of it is the same bytes.
    assert_eq!(dump(&Value::Hash(h)), payload(&v, 12));
}

#[test]
fn field_ttls_round_trip() {
    let far = 4102444800000u64;
    for packed in [true, false] {
        let mut h = Dict::from_pairs(
            (0..if packed { 3 } else { 600 })
                .map(|i| (format!("f{i}").into_bytes(), b"v".to_vec()))
                .collect(),
        );
        assert_eq!(h.is_packed(), packed);
        h.set_ttl(b"f1", far);
        h.set_ttl(b"f2", far + 5);
        let value = Value::Hash(h.clone());
        let back = restore(&dump(&value)).unwrap();
        let Value::Hash(b) = &back else { panic!() };
        assert_eq!(*b, h);
        assert_eq!((b.ttl(b"f0"), b.ttl(b"f2")), (None, Some(far + 5)));

        let mut ks = Keyspace::new(16);
        ks.db(0).set(b"h".to_vec(), Entry::new(value.clone()));
        ks.db(0)
            .set(b"s".to_vec(), Entry::new(Value::Str(b"x".to_vec().into())));
        let mut out = Vec::new();
        write(&ks, &mut out).unwrap();
        assert_eq!(&out[..9], b"REDIS0012");
        let (mut ks, _) = read(&out, 16).unwrap();
        match &ks.db(0).get(b"h").unwrap().value {
            Value::Hash(b) => assert_eq!(*b, h),
            other => panic!("{other:?}"),
        }
        assert_eq!(ks.db(0).field_expiring_count(), 1);
    }
    // Without field deadlines a file stays at RDB 11.
    let mut ks = Keyspace::new(16);
    ks.db(0)
        .set(b"s".to_vec(), Entry::new(Value::Str(b"x".to_vec().into())));
    let mut out = Vec::new();
    write(&ks, &mut out).unwrap();
    assert_eq!(&out[..9], b"REDIS0011");
}

/// A hash with field TTLs in Valkey's form (type 22 from RDB 80 on).
fn valkey_hash(fields: &[(&str, &str, i64)]) -> Vec<u8> {
    let mut v = vec![VALKEY_TYPE_HASH_2];
    len(&mut v, fields.len() as u64);
    for (f, val, at) in fields {
        s(&mut v, f.as_bytes());
        s(&mut v, val.as_bytes());
        v.extend(at.to_le_bytes());
    }
    v
}

#[test]
fn reads_valkey_9_files() {
    let mut body = Vec::new();
    body.push(OP_AUX);
    s(&mut body, b"valkey-ver");
    s(&mut body, b"9.0.9");
    body.extend([OP_SELECTDB, 0]);
    // A slot import in progress (cluster mode): job name, ranges.
    body.push(OP_VALKEY_SLOT_IMPORT);
    s(&mut body, &[b'j'; 40]);
    body.extend([1, 0, 0x40 | 0x3f, 0xff]);
    // Type 22 is Valkey's hash with field TTLs: none, and one long past.
    body.extend([VALKEY_TYPE_HASH_2, 1, b'h']);
    body.extend(&valkey_hash(&[("keep", "1", -1), ("gone", "2", 1000)])[1..]);
    body.extend([TYPE_STRING, 1, b's', 1, b'v']);
    for magic in [&b"VALKEY080"[..], b"VALKEY081"] {
        let (mut ks, stats) = read(&file(magic, &body), 16).unwrap();
        assert_eq!(stats.keys, 2);
        assert_eq!(stats.expired_fields, 1);
        assert_eq!(hash(&mut ks, "h"), kv(&[("keep", "1")]));
    }

    // A live field TTL is kept.
    let mut live = vec![VALKEY_TYPE_HASH_2, 3, b'k', b'e', b'y'];
    live.extend(&valkey_hash(&[("f", "v", 4102444800000)])[1..]);
    let (mut ks, _) = read(&file(b"VALKEY080", &live), 16).unwrap();
    match &ks.db(0).get(b"key").unwrap().value {
        Value::Hash(h) => assert_eq!(h.ttl(b"f"), Some(4102444800000)),
        other => panic!("{other:?}"),
    }

    // Valkey 9.2's path hashes are a type NameoKV doesn't have.
    let what = unsupported(&file(
        b"VALKEY081",
        &[VALKEY_TYPE_PATH_HASH, 2, b'p', b'h', 0],
    ));
    assert!(
        what.contains("path hashes") && what.contains("\"ph\""),
        "{what}"
    );
    // The same code from a Redis file is Redis's pre-GA listpack hash.
    let mut redis23 = vec![TYPE_HASH_LISTPACK_EX_PRE_GA, 1, b'h'];
    s(&mut redis23, &lp(&[b"f", b"v", b"0"]));
    let (mut ks, _) = read(&file(b"REDIS0012", &redis23), 16).unwrap();
    assert_eq!(hash(&mut ks, "h"), kv(&[("f", "v")]));

    // Versions: Valkey's magic only from 80, Redis's only up to 17.
    for bad in [&b"VALKEY011"[..], b"VALKEY082", b"REDIS0018", b"REDIS0080"] {
        assert!(
            matches!(
                read(&file(bad, &[]), 16),
                Err(RdbError::UnsupportedVersion(_))
            ),
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
    // Valkey 9.2's whole-file compression.
    assert!(unsupported(b"VCS\x01\x02\x03\x04\x05\x06").contains("rdbcompression"));
    assert!(matches!(read(b"VALKEY", 16), Err(RdbError::Truncated)));
}

#[test]
fn restores_valkey_9_dumps() {
    let v = valkey_hash(&[("a", "1", -1), ("b", "2", 1000)]);
    for version in [80, 81] {
        let Value::Hash(h) = restore(&payload(&v, version)).unwrap() else {
            panic!("hash")
        };
        assert_eq!(h.len(), 1);
    }
    assert_eq!(
        restore(&payload(&v, 82)).unwrap_err(),
        RestoreError::VersionOrChecksum
    );
    // Read as Redis's type 22 (pre-GA table hash), these bytes are not a hash.
    assert!(restore(&payload(&v, 12)).is_err());
    let live = valkey_hash(&[("a", "1", 4102444800000)]);
    let Value::Hash(h) = restore(&payload(&live, 80)).unwrap() else {
        panic!("hash")
    };
    assert_eq!(h.ttl(b"a"), Some(4102444800000));
}

/// An empty type 27 stream with one group whose PEL holds `nacked`
/// entries given back with XNACK (owned by no consumer).
fn stream_27(nacked: u64) -> Vec<u8> {
    let mut v = vec![TYPE_STREAM_LISTPACKS_5];
    // No nodes, length 0, last ID 5-0, first ID, max deleted, added 5.
    v.extend([0, 0, 5, 0, 0, 0, 5, 0, 5]);
    v.push(1); // groups
    s(&mut v, b"g");
    v.extend([5, 0, 5]); // last ID, entries read
    len(&mut v, nacked); // group PEL
    for i in 0..nacked {
        v.extend([0u8; 8]);
        v.extend((i + 1).to_be_bytes());
        v.extend(0u64.to_le_bytes()); // delivery time
        v.push(1); // deliveries
    }
    v.push(0); // consumers
    len(&mut v, nacked); // the NACK zone
    for i in 0..nacked {
        v.extend([0u8; 8]);
        v.extend((i + 1).to_be_bytes());
    }
    // IDMP: duration, max entries, no producers, two counters.
    v.extend([0x40, 100, 0x40, 100, 0, 0, 0]);
    v
}

#[test]
fn reads_redis_8_8_to_8_12_additions() {
    let mut body = Vec::new();
    // Redis 8.10 templates: ID 7 has fields a, b.
    body.extend([OP_HASH_TEMPLATE, 7, 2, 1, b'a', 1, b'b']);
    // Redis 8.12: no-evict mark, then a key.
    body.extend([OP_KEY_NOEVICT, TYPE_STRING, 2, b'n', b'e', 1, b'v']);
    // Template hashes, a listpack (template ID first) and strings.
    body.extend([TYPE_HASH_TMPL_LP_REF, 2, b't', b'1']);
    s(&mut body, &lp(&[b"7", b"1", b"2"]));
    body.extend([TYPE_HASH_TMPL_ARRAY_REF, 2, b't', b'2', 7, 1, b'x', 1, b'y']);
    // Module metadata its module marked ignorable: a UINT, then the end.
    body.extend([OP_KEY_META, 1]);
    body.extend(1u32.to_le_bytes());
    body.extend([2, 5, 0]);
    body.extend([TYPE_STRING, 2, b'm', b'k', 1, b'v']);
    // Sets with member TTLs: no TTL, and one past (min TTL first).
    body.extend([TYPE_SET_LISTPACK_EX, 2, b's', b'1']);
    body.extend(1000u64.to_le_bytes());
    s(&mut body, &lp(&[b"x", b"0", b"y", b"1000"]));
    body.extend([TYPE_SET_METADATA, 2, b's', b'2']);
    body.extend(1000u64.to_le_bytes());
    body.extend([2, 0, 1, b'a', 1, 1, b'b']);
    // A Redis 8.8 stream whose group has nothing NACKed.
    body.extend([TYPE_STREAM_LISTPACKS_5, 2, b's', b't']);
    body.extend(&stream_27(0)[1..]);
    // A module's global data, empty.
    body.extend([OP_MODULE_AUX, 0x81]);
    body.extend(0x1234u64.to_be_bytes());
    body.extend([2, 2, 0]);

    let (mut ks, stats) = read(&file(b"REDIS0017", &body), 16).unwrap();
    assert_eq!(stats.keys, 7);
    assert_eq!(stats.expired_fields, 2);
    assert_eq!(hash(&mut ks, "t1"), kv(&[("a", "1"), ("b", "2")]));
    assert_eq!(hash(&mut ks, "t2"), kv(&[("a", "x"), ("b", "y")]));
    assert_eq!(set(&mut ks, "s1"), [b"x".to_vec()]);
    assert_eq!(set(&mut ks, "s2"), [b"a".to_vec()]);
    let Value::Stream(st) = &ks.db(0).get(b"st").unwrap().value else {
        panic!("stream")
    };
    assert_eq!(st.groups.len(), 1);

    // An unknown template, and a template reference in a DUMP payload.
    let mut orphan = vec![TYPE_HASH_TMPL_ARRAY_REF, 1, b'h', 9, 1, b'x', 1, b'y'];
    assert!(matches!(
        read(&file(b"REDIS0017", &orphan), 16),
        Err(RdbError::Corrupt(_))
    ));
    orphan.splice(1..3, []);
    assert_eq!(
        restore(&payload(&orphan, 17)).unwrap_err(),
        RestoreError::BadData
    );
}

#[test]
fn refuses_what_redis_8_8_to_8_12_has_and_nameokv_does_not() {
    let key = |kind: u8, value: &[u8]| {
        let mut b = vec![kind, 3, b'k', b'e', b'y'];
        b.extend(value);
        file(b"REDIS0017", &b)
    };
    let mut meta = vec![OP_KEY_META, 1];
    // Class META-ABCD, version 1, flags 0 (must not be ignored).
    let name = (1 << 12) | (2 << 6) | 3; // A=0 B=1 C=2 D=3
    let spec: u32 = ((name << 5) | 1) << 3;
    meta.extend(spec.to_le_bytes());
    meta.extend([5, 1, b'x', 0, TYPE_STRING, 3, b'k', b'e', b'y', 1, b'v']);
    let cases = [
        (file(b"REDIS0017", &meta), "module metadata META-ABCD"),
        (key(TYPE_ARRAY, &[0]), "arrays"),
        (key(TYPE_BITMAP, &[0]), "roaring bitmaps"),
        (key(TYPE_STREAM_LISTPACKS_5, &stream_27(1)[1..]), "XNACK"),
    ];
    for (f, want) in cases {
        let what = unsupported(&f);
        assert!(what.contains(want) && what.contains("\"key\""), "{what}");
    }

    // Module values and module global data name the module.
    let id = |name: &[u8; 9]| {
        name.iter().fold(0u64, |acc, c| {
            acc << 6 | MODULE_CHARS.iter().position(|m| m == c).unwrap() as u64
        }) << 10
            | 3
    };
    let mut json = vec![TYPE_MODULE_2, 1, b'j', 0x81];
    json.extend(id(b"ReJSON-RL").to_be_bytes());
    assert!(unsupported(&file(b"REDIS0012", &json)).contains("module ReJSON-RL"));
    let mut aux = vec![OP_MODULE_AUX, 0x81];
    aux.extend(id(b"search---").to_be_bytes());
    aux.extend([2, 2, 5, 1, b'x', 0]);
    assert!(unsupported(&file(b"REDIS0012", &aux)).contains("module search---"));
}

#[test]
fn restores_redis_8_10_template_hashes() {
    // Field names as strings (format 1), values in a listpack.
    let mut v = vec![TYPE_HASH_TMPL_LP, 1, 2, 1, b'a', 1, b'b'];
    s(&mut v, &lp(&[b"3", b"1", b"2"]));
    // Field names in a listpack (format 0), values as strings.
    let mut w = vec![TYPE_HASH_TMPL_ARRAY, 0];
    s(&mut w, &lp(&[b"a", b"b"]));
    w.extend([1, b'1', 1, b'2']);
    // Module metadata that may be ignored before the type.
    let mut m = vec![OP_KEY_META, 1];
    m.extend(1u32.to_le_bytes());
    m.push(0);
    m.extend(&w);
    for p in [&v, &w, &m] {
        let Value::Hash(h) = restore(&payload(p, 15)).unwrap() else {
            panic!("hash")
        };
        assert_eq!(
            (h.get(b"a"), h.get(b"b")),
            (Some(&b"1"[..]), Some(&b"2"[..]))
        );
    }
    // A value missing.
    let mut short = vec![TYPE_HASH_TMPL_LP, 1, 2, 1, b'a', 1, b'b'];
    s(&mut short, &lp(&[b"3", b"1"]));
    assert_eq!(
        restore(&payload(&short, 15)).unwrap_err(),
        RestoreError::BadData
    );
    // Redis 8 skips the checksum when it is 0; so do we.
    let mut no_crc = payload(&v, 17);
    let n = no_crc.len();
    no_crc[n - 8..].fill(0);
    assert!(restore(&no_crc).is_ok());
    assert_eq!(
        restore(&payload(&v, 18)).unwrap_err(),
        RestoreError::VersionOrChecksum
    );
}

#[test]
fn reads_the_short_backlens_of_rdb_14_and_15() {
    // Redis 8.8 - 8.10 wrote the back-length of a 16383-byte entry as
    // `7f ff` instead of `00 ff ff`; only files of those versions have it.
    let big = vec![b'x'; 16378];
    let good = lp(&[&big, b"next"]);
    let at = 6 + 16383;
    let mut short = good[..at].to_vec();
    short.extend([0x7f, 0xff]);
    short.extend(&good[at + 3..]);
    let total = short.len() as u32;
    short[..4].copy_from_slice(&total.to_le_bytes());
    let mut body = vec![TYPE_LIST_QUICKLIST_2, 1, b'l', 1, 2];
    s(&mut body, &short);
    for magic in [&b"REDIS0014"[..], b"REDIS0015"] {
        let (mut ks, _) = read(&file(magic, &body), 16).unwrap();
        let Value::List(l) = &ks.db(0).get(b"l").unwrap().value else {
            panic!("list")
        };
        assert_eq!(l.len(), 2);
        assert_eq!(l[1], b"next");
    }
    assert!(read(&file(b"REDIS0013", &body), 16).is_err());
}

#[test]
fn names_modules_and_metadata_classes() {
    assert_eq!(
        meta_class_name((((63 << 18) | (62 << 12) | (26 << 6)) << 8) | 0x0f),
        "META--_aA"
    );
    assert_eq!(module_name(u64::MAX), "_________");
}

/// Found by the fuzzer: a hash field deadline beyond the reference
/// server's limit (2^48 - 1 ms) loaded, and the file NameoKV then wrote
/// didn't read back. Such a file is corrupt, as on the reference server.
#[test]
fn refuses_field_deadlines_out_of_range() {
    let data = include_bytes!("../../../../fuzz/seeds/rdb/regress-field-ttl-range.rdb");
    let Err(err) = crate::rdb::read(data, 16) else {
        panic!("loaded a field deadline out of range");
    };
    assert!(
        err.to_string().contains("hash field TTL out of range"),
        "{err}"
    );

    // At the limit a field loads, writes and reads back.
    let mut ks = Keyspace::default();
    let at = (1u64 << 48) - 1;
    ks.db(0).set(
        b"h".to_vec(),
        Entry::new(Value::Hash(Dict::from_triples(vec![(
            b"f".to_vec(),
            b"v".to_vec(),
            Some(at),
        )]))),
    );
    let mut out = Vec::new();
    crate::rdb::write(&ks, &mut out).unwrap();
    let (mut again, _) = crate::rdb::read(&out, 16).unwrap();
    let Some(Value::Hash(h)) = again.db(0).get(b"h").map(|e| e.value.clone()) else {
        panic!("hash missing");
    };
    assert_eq!(h.ttl(b"f"), Some(at));
}
