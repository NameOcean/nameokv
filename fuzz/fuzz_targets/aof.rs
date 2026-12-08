//! The AOF loader: arbitrary bytes as the incremental file (and, when the
//! input starts with "REDIS", as an RDB-preamble base). Loading either
//! succeeds or returns an error; it never panics.
#![no_main]

use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;
use nameokv_server::aof;

fn dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let d = std::env::temp_dir().join(format!("nameokv-fuzz-aof-{}", std::process::id()));
        fs::create_dir_all(&d).unwrap();
        d
    })
}

fuzz_target!(|data: &[u8]| {
    let d = dir();
    let (base, incr) = if data.starts_with(b"REDIS") {
        (data, &[][..])
    } else {
        (&[][..], data)
    };
    fs::write(
        d.join("f.manifest"),
        "file f.1.base.aof seq 1 type b\nfile f.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
    fs::write(d.join("f.1.base.aof"), base).unwrap();
    fs::write(d.join("f.1.incr.aof"), incr).unwrap();
    let _ = aof::load(d, "f", 16);
});
