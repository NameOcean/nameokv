//! Buffers for replies that copy stored bytes (GET, MGET, HGET, ...),
//! reused per thread: the reply is encoded into the connection's output
//! and its buffer comes back here, so a read costs a copy but no
//! allocation.

use std::cell::RefCell;

use nameokv_protocol::Frame;

/// Buffers kept per thread, and the largest kept (bigger ones are freed:
/// a few huge values shouldn't stay allocated).
const KEPT: usize = 64;
const KEPT_CAPACITY: usize = 4096;

thread_local! {
    static POOL: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// A bulk string reply holding a copy of `bytes`.
pub fn bulk(bytes: &[u8]) -> Frame {
    let mut buf = if bytes.len() <= KEPT_CAPACITY {
        POOL.with(|p| p.borrow_mut().pop()).unwrap_or_default()
    } else {
        Vec::new()
    };
    buf.extend_from_slice(bytes);
    Frame::Bulk(buf)
}

/// Takes back the buffers of a reply that has been encoded.
pub fn recycle(reply: Frame) {
    match reply {
        Frame::Bulk(buf) => keep(buf),
        Frame::Array(items) => {
            for item in items {
                if let Frame::Bulk(buf) = item {
                    keep(buf);
                }
            }
        }
        _ => {}
    }
}

fn keep(mut buf: Vec<u8>) {
    if buf.capacity() == 0 || buf.capacity() > KEPT_CAPACITY {
        return;
    }
    POOL.with(|p| {
        let mut p = p.borrow_mut();
        if p.len() < KEPT {
            buf.clear();
            p.push(buf);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffers_come_back_and_huge_ones_dont_stay() {
        let r = bulk(b"hello");
        let Frame::Bulk(ref b) = r else { panic!() };
        let ptr = b.as_ptr();
        recycle(r);
        let Frame::Bulk(b) = bulk(b"world") else {
            panic!()
        };
        assert_eq!(b, b"world");
        assert_eq!(b.as_ptr(), ptr, "the buffer was reused");
        recycle(Frame::Bulk(b));
        recycle(bulk(&vec![0; KEPT_CAPACITY + 1]));
        POOL.with(|p| assert!(p.borrow().iter().all(|b| b.capacity() <= KEPT_CAPACITY)));
    }
}
