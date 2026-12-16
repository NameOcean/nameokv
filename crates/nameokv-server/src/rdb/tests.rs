use std::collections::VecDeque;

use crate::dict::Dict;
use crate::members::Members;
use std::time::{Duration, Instant};

use super::*;
use crate::db::{Entry, Keyspace, Store, Value};
use crate::zset::ZSet;

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn sample_store() -> Store {
    let mut s = Store::default();
    s.set(b("str"), Entry::new(Value::Str(b("hello").into())));
    s.set(b("int"), Entry::new(Value::Str(b("-12345").into())));
    s.set(b("not-canonical"), Entry::new(Value::Str(b("007").into())));
    s.set(b("big"), Entry::new(Value::Str(vec![b'x'; 20_000].into())));
    s.set(
        b("ttl"),
        Entry::with_expiry(
            Value::Str(b("soon").into()),
            Some(Instant::now() + Duration::from_secs(3600)),
        ),
    );
    s.set(
        b("list"),
        Entry::new(Value::List(Box::new(VecDeque::from([
            b("a"),
            b("1"),
            b(""),
        ])))),
    );
    s.set(
        b("set"),
        Entry::new(Value::Set(Members::from([b("x"), b("y")]))),
    );
    s.set(
        b("hash"),
        Entry::new(Value::Hash(Dict::from([
            (b("f"), b("v")),
            (b("n"), b("42")),
        ]))),
    );
    let mut z = ZSet::default();
    z.insert(b("lo"), f64::NEG_INFINITY);
    z.insert(b("mid"), 1.5);
    z.insert(b("hi"), f64::INFINITY);
    s.set(b("zset"), Entry::new(Value::ZSet(z)));
    s.set(
        b("stream"),
        Entry::new(Value::Stream(Box::new(sample_stream()))),
    );
    s.set(b("empty-stream"), Entry::new(Value::Stream(Box::default())));
    s
}

/// 250 entries (three nodes), mixed field sets, deletions, and a group
/// with two consumers and pending entries.
fn sample_stream() -> crate::stream::Stream {
    use crate::stream::{Consumer, Group, Pending, Stream, StreamId};
    let mut st = Stream::default();
    for i in 1..=250u64 {
        let fields: Vec<Vec<u8>> = if i % 7 == 0 {
            vec![
                b("other"),
                i.to_string().into_bytes(),
                b("x"),
                vec![b'y'; 300],
            ]
        } else {
            vec![b("n"), i.to_string().into_bytes(), b("tag"), b("abc")]
        };
        st.push(
            StreamId::new(1000 + i / 3, i % 3),
            fields.into_boxed_slice(),
        );
    }
    st.delete(StreamId::new(1001, 0));
    st.delete(StreamId::new(1050, 1));
    let mut g = Group {
        last_id: StreamId::new(1010, 0),
        entries_read: Some(30),
        ..Group::default()
    };
    for (id, who) in [
        (StreamId::new(1002, 0), "alice"),
        (StreamId::new(1003, 1), "bob"),
    ] {
        g.pending.insert(
            id,
            Pending {
                consumer: b(who),
                delivered_ms: 1_700_000_000_123,
                deliveries: 2,
            },
        );
        g.consumers.entry(b(who)).or_default().pending.insert(id);
    }
    g.consumers.get_mut(&b("alice")).unwrap().seen_ms = 1_700_000_000_500;
    g.consumers.get_mut(&b("alice")).unwrap().active_ms = Some(1_700_000_000_400);
    g.consumers.insert(
        b("idle"),
        Consumer {
            seen_ms: 5,
            active_ms: None,
            ..Consumer::default()
        },
    );
    st.groups.insert(b("g1"), g);
    st.groups.insert(
        b("unread"),
        Group {
            entries_read: None,
            ..Group::default()
        },
    );
    st
}

fn dump(s: &mut Store) -> Vec<(String, String)> {
    let keys = s.keys(b"*");
    let mut out: Vec<(String, String)> = keys
        .into_iter()
        .map(|k| {
            let e = s.get(&k).unwrap();
            let v = match &e.value {
                Value::Str(v) => format!("str:{}", String::from_utf8_lossy(v)),
                Value::List(l) => format!("list:{l:?}"),
                Value::Set(set) => {
                    let mut m: Vec<_> = set.iter().collect();
                    m.sort();
                    format!("set:{m:?}")
                }
                Value::Hash(h) => {
                    let mut m: Vec<_> = h.iter().collect();
                    m.sort();
                    format!("hash:{m:?}")
                }
                Value::ZSet(z) => format!("zset:{:?}", z.iter().collect::<Vec<_>>()),
                // Node sizes differ after a load (deleted entries are not
                // saved); their boundaries don't.
                Value::Stream(st) => {
                    let masters: Vec<_> = st.nodes.iter().map(|n| n.master).collect();
                    let mut st = st.clone();
                    st.nodes.clear();
                    format!("stream:{masters:?} {st:?}")
                }
            };
            let ttl = e.expires_at().map(|_| " (ttl)").unwrap_or("");
            (String::from_utf8_lossy(&k).into_owned(), v + ttl)
        })
        .collect();
    out.sort();
    out
}

#[test]
fn roundtrips_every_type() {
    let mut original = sample_store();
    let mut bytes = Vec::new();
    write(&Keyspace::from(original.clone()), &mut bytes).unwrap();
    assert!(bytes.starts_with(b"REDIS0011"));

    let (mut loaded, stats) = read(&bytes, 16).unwrap();
    assert_eq!(stats.keys, 11);
    assert_eq!(dump(loaded.db(0)), dump(&mut original));

    // The TTL survives within a second.
    let at = loaded.db(0).get(b"ttl").unwrap().expires_at().unwrap();
    let left = at.saturating_duration_since(Instant::now()).as_secs();
    assert!((3598..=3600).contains(&left), "{left}");
}

#[test]
fn skips_expired_keys() {
    let mut s = Store::default();
    s.set(
        b("gone"),
        Entry::with_expiry(Value::Str(b("x").into()), Some(Instant::now())),
    );
    s.set(b("kept"), Entry::new(Value::Str(b("y").into())));
    let mut bytes = Vec::new();
    write(&Keyspace::from(s), &mut bytes).unwrap();
    let (loaded, stats) = read(&bytes, 16).unwrap();
    assert_eq!(stats.keys, 1);
    assert_eq!(loaded.len(), 1);
}

#[test]
fn detects_corruption() {
    let mut bytes = Vec::new();
    write(&Keyspace::from(sample_store()), &mut bytes).unwrap();

    let mut flipped = bytes.clone();
    flipped[20] ^= 0xff;
    assert!(read(&flipped, 16).is_err());

    assert!(matches!(
        read(&bytes[..bytes.len() - 3], 16),
        Err(RdbError::Truncated)
    ));
    assert!(matches!(read(b"NOTREDIS0011", 16), Err(RdbError::BadMagic)));
    assert!(matches!(
        read(b"REDIS0099\xff", 16),
        Err(RdbError::UnsupportedVersion(99))
    ));

    // A zero checksum means "not computed" and is accepted.
    let mut no_crc = bytes.clone();
    let n = no_crc.len();
    no_crc[n - 8..].fill(0);
    assert!(read(&no_crc, 16).is_ok());
}

#[test]
fn reads_compact_encodings_and_old_opcodes() {
    let mut f = b"REDIS0009".to_vec();
    f.extend([OP_SELECTDB, 0]);
    // String, LZF compressed: "aaaaaa".
    f.extend([TYPE_STRING, 1, b'c', 0xC3, 4, 6, 0, b'a', 0x60, 0]);
    // Seconds-based expiry far in the future, then an intset set {1, 2}.
    f.push(OP_EXPIRETIME);
    f.extend(u32::MAX.to_le_bytes());
    let intset = [2, 0, 0, 0, 2, 0, 0, 0, 1, 0, 2, 0];
    f.extend([TYPE_SET_INTSET, 1, b's', intset.len() as u8]);
    f.extend(intset);
    // Idle and freq hints before a key are skipped.
    f.extend([OP_IDLE, 5, OP_FREQ, 3]);
    // Hash as listpack: f -> 7.
    let lp = [10, 0, 0, 0, 2, 0, 0x81, b'f', 2, 0x07, 1, 0xFF];
    let mut lp = lp.to_vec();
    lp[0] = lp.len() as u8;
    f.extend([TYPE_HASH_LISTPACK, 1, b'h', lp.len() as u8]);
    f.extend(&lp);
    // A key in database 1.
    f.extend([OP_SELECTDB, 1, TYPE_STRING, 1, b'x', 1, b'y']);
    f.push(OP_EOF);
    let crc = crc64::update(0, &f);
    f.extend(crc.to_le_bytes());

    let (mut store, stats) = read(&f, 16).unwrap();
    assert_eq!(stats.keys, 4);
    assert_eq!(stats.max_db, 1);
    assert_eq!(dump(store.db(1)), vec![("x".into(), "str:y".into())]);
    assert_eq!(
        dump(store.db(0)),
        vec![
            ("c".into(), "str:aaaaaa".into()),
            ("h".into(), "hash:[([102], [55])]".into()),
            ("s".into(), "set:[[49], [50]] (ttl)".into()),
        ]
    );
}

#[test]
fn reports_unsupported_types() {
    let mut f = b"REDIS0011".to_vec();
    f.extend([7, 1, b'k', 0]); // a module value
    match read(&f, 16) {
        Err(RdbError::Unsupported(msg)) => {
            assert!(msg.contains("module") && msg.contains("\"k\""), "{msg}")
        }
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("module value loaded"),
    }
}

#[test]
fn save_is_atomic_and_loadable() {
    let dir = std::env::temp_dir().join(format!("nameokv-rdb-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("dump.rdb");
    save_to_path(&Keyspace::from(sample_store()), &path).unwrap();
    let (store, _) = load_from_path(&path, 16).unwrap();
    assert_eq!(store.len(), 11);
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("temp-"))
        .collect();
    assert!(leftovers.is_empty());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn roundtrips_several_databases() {
    let mut ks = Keyspace::default();
    ks.db(0)
        .set(b("a"), Entry::new(Value::Str(b("zero").into())));
    ks.db(5)
        .set(b("a"), Entry::new(Value::Str(b("five").into())));
    ks.db(15)
        .set(b("z"), Entry::new(Value::Str(b("last").into())));
    let mut bytes = Vec::new();
    write(&ks, &mut bytes).unwrap();
    let (mut loaded, stats) = read(&bytes, 16).unwrap();
    assert_eq!((stats.keys, stats.max_db), (3, 15));
    assert_eq!(dump(loaded.db(5)), vec![("a".into(), "str:five".into())]);
    assert_eq!(loaded.db(1).len(), 0);
    // Too few databases configured for this file:
    assert!(matches!(
        read(&bytes, 8),
        Err(RdbError::NoDatabase {
            db: 15,
            databases: 8
        })
    ));
}

/// Found by fuzzing: a file naming a high database used to get every
/// database up to it before it was refused. Keys that have expired don't
/// count.
#[test]
fn a_database_past_the_last_is_refused() {
    let with = |expire_ms: u64| {
        let mut f = b"REDIS0011".to_vec();
        f.extend([OP_SELECTDB, 0x81]);
        f.extend((u64::MAX - 1).to_be_bytes());
        f.push(OP_EXPIRETIME_MS);
        f.extend(expire_ms.to_le_bytes());
        f.extend([TYPE_STRING, 1, b'k', 1, b'v', OP_EOF]);
        let crc = crc64::update(0, &f);
        f.extend(crc.to_le_bytes());
        f
    };
    let e = read(&with(u64::MAX / 4), 16).err().unwrap();
    assert!(e.to_string().contains("18446744073709551614"), "{e}");
    assert_eq!(read(&with(1000), 16).unwrap().1.expired, 1);
}

/// A file large enough to load with worker threads: every key arrives,
/// in its own database (one past the default 16 included), with its TTL, and a corrupt file is still refused.
#[test]
fn large_files_load_in_parallel() {
    let mut ks = Keyspace::new(21);
    let value = vec![b'v'; 40];
    for i in 0..60_000u32 {
        let db = [0, 3, 20][i as usize % 3];
        let entry = if i % 7 == 0 {
            Entry::with_expiry(
                Value::Str(value.clone().into()),
                Some(Instant::now() + Duration::from_secs(3600)),
            )
        } else {
            Entry::new(Value::Str(format!("{i}").into_bytes().into()))
        };
        ks.db(db).set(format!("key:{i}").into_bytes(), entry);
    }
    ks.db(3)
        .set(b("big"), Entry::new(Value::Str(vec![b'x'; 4 << 20].into())));
    let mut bytes = Vec::new();
    write(&ks, &mut bytes).unwrap();
    assert!(
        bytes.len() > 4 << 20,
        "{} bytes: not the parallel path",
        bytes.len()
    );

    let (mut loaded, stats) = read(&bytes, 21).unwrap();
    assert_eq!((stats.keys, stats.max_db), (60_001, 20));
    for db in [0, 3, 20] {
        assert_eq!(dump(loaded.db(db)), dump(ks.db(db)), "database {db}");
    }
    assert!(loaded.db(0).get(b"key:0").unwrap().expires_at().is_some());

    let mut flipped = bytes.clone();
    let at = bytes.len() / 2;
    flipped[at] ^= 0x01;
    assert!(read(&flipped, 21).is_err());
    // A file cut short is refused too.
    assert!(read(&bytes[..bytes.len() - 100], 21).is_err());
}

/// RESIZEDB counts the keys actually written: expired ones that weren't
/// swept yet are left out of both counts.
#[test]
fn resizedb_counts_only_live_keys() {
    let mut s = Store::default();
    let past = Some(Instant::now());
    let future = Some(Instant::now() + Duration::from_secs(3600));
    for i in 0..3000 {
        let at = [None, past, future][i % 3];
        s.set(
            format!("k{i}").into_bytes(),
            Entry::with_expiry(Value::Str(b("v").into()), at),
        );
    }
    let mut bytes = Vec::new();
    write(&Keyspace::from(s), &mut bytes).unwrap();
    // SELECTDB 0, RESIZEDB 2000 keys, 1000 with a TTL (14-bit lengths).
    let header = [0xFE, 0, 0xFB, 0x47, 0xD0, 0x43, 0xE8];
    assert!(bytes.windows(header.len()).any(|w| w == header));
    assert_eq!(read(&bytes, 16).unwrap().1.keys, 2000);
}

/// A writer that fails part way: the error comes back, and no encoding
/// thread is left waiting.
#[test]
fn write_returns_the_writers_error() {
    struct Failing(usize);
    impl std::io::Write for Failing {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.0 < buf.len() {
                return Err(std::io::Error::other("disk full"));
            }
            self.0 -= buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut s = Store::default();
    for i in 0..20_000 {
        s.set(
            format!("key:{i}").into_bytes(),
            Entry::new(Value::Str(vec![b'v'; 500].into())),
        );
    }
    let ks = Keyspace::from(s);
    for room in [0, 100, 1 << 20] {
        let err = write(&ks, Failing(room)).unwrap_err();
        assert_eq!(err.to_string(), "disk full", "room {room}");
    }
    let mut bytes = Vec::new();
    write(&ks, &mut bytes).unwrap();
    assert_eq!(read(&bytes, 16).unwrap().1.keys, 20_000);
}

/// A snapshot (BGSAVE's) shares the stripes and keeps what they held:
/// writes after it, new keys and deletes included, go to copies.
#[test]
fn snapshot_is_copy_on_write() {
    let str_of = |e: Option<&mut Entry>| match e.map(|e| &e.value) {
        Some(Value::Str(v)) => Some(String::from_utf8(v.to_vec()).unwrap()),
        _ => None,
    };
    let mut ks = Keyspace::default();
    for i in 0..5000 {
        ks.db(0).set(
            format!("key:{i}").into_bytes(),
            Entry::new(Value::Str(b("old").into())),
        );
    }
    let snapshot = ks.clone();
    for i in (0..5000).step_by(2) {
        ks.db(0).set(
            format!("key:{i}").into_bytes(),
            Entry::new(Value::Str(b("new").into())),
        );
    }
    ks.db(0).remove(b"key:1");
    ks.db(0)
        .set(b("added"), Entry::new(Value::Str(b("x").into())));

    let mut bytes = Vec::new();
    super::encode::write_snapshot(snapshot, &mut bytes).unwrap();
    let (mut saved, _) = read(&bytes, 16).unwrap();
    assert_eq!(saved.db(0).len(), 5000);
    assert_eq!(str_of(saved.db(0).get(b"key:0")), Some("old".into()));
    assert_eq!(str_of(saved.db(0).get(b"key:1")), Some("old".into()));
    assert!(saved.db(0).get(b"added").is_none());

    assert_eq!(ks.db(0).len(), 5000);
    assert_eq!(str_of(ks.db(0).get(b"key:0")), Some("new".into()));
    assert_eq!(str_of(ks.db(0).get(b"key:3")), Some("old".into()));
    assert!(ks.db(0).get(b"key:1").is_none());
}

#[test]
fn a_consumer_may_have_an_empty_name() {
    let mut ks = Keyspace::new(16);
    let mut st = sample_stream();
    for g in st.groups.values_mut() {
        let Some((_, c)) = g.consumers.pop_first() else {
            continue;
        };
        for id in &c.pending {
            g.pending.get_mut(id).unwrap().consumer = Vec::new();
        }
        g.consumers.insert(Vec::new(), c);
    }
    ks.db(0)
        .set(b("s"), Entry::new(Value::Stream(Box::new(st))));
    let mut out = Vec::new();
    write(&ks, &mut out).unwrap();
    let (mut again, _) = read(&out, 16).unwrap();
    assert_eq!(dump(again.db(0)), dump(ks.db(0)));
}
