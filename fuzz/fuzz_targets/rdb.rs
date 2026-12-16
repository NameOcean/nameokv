//! The RDB loader and DUMP payload decoder: malformed input is an error,
//! never a panic or an unbounded allocation. A file that loads can be
//! written back and loads again with the same keys.
#![no_main]

use libfuzzer_sys::fuzz_target;
use nameokv_server::rdb;

fuzz_target!(|data: &[u8]| {
    let _ = rdb::restore(data);
    if let Ok((ks, _)) = rdb::read(data, 16) {
        let mut out = Vec::new();
        rdb::write(&ks, &mut out).expect("write to memory");
        let (again, _) = rdb::read(&out, 16).expect("re-read our own RDB output");
        assert_eq!(again.len(), ks.len());
    }
});
