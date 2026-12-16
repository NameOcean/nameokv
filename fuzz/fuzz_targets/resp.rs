//! The RESP parser: never panics, never reads past what it reports using,
//! and a parsed frame survives an encode/parse round trip (but for line
//! breaks in one-line replies, which are written as spaces).
#![no_main]

use libfuzzer_sys::fuzz_target;
use nameokv_protocol::parse;

fuzz_target!(|data: &[u8]| {
    let mut buf = data;
    // Parse the whole buffer as a pipeline, as a connection would.
    while let Ok(Some((frame, used))) = parse(buf) {
        assert!(used > 0 && used <= buf.len(), "bad length {used}");
        let bytes = frame.to_bytes();
        match parse(&bytes) {
            Ok(Some((again, n))) => {
                assert_eq!(n, bytes.len());
                assert_eq!(again.to_bytes(), bytes);
                let text = format!("{frame:?}");
                if !text.contains("\\r") && !text.contains("\\n") {
                    assert_eq!(again, frame);
                }
            }
            other => panic!("re-encoded frame did not parse: {other:?}"),
        }
        buf = &buf[used..];
    }
});
