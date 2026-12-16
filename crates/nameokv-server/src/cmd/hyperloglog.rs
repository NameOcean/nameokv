//! `PFADD`, `PFCOUNT`, `PFMERGE`: HyperLogLog in strings (see [`crate::hll`]).

use nameokv_protocol::Frame;

use super::{Args, lookup, note_if_missing};
use crate::db::{Entry, Keys, Value};
use crate::hll;
use crate::notify::{self, STRING};

/// The HyperLogLog at `key`: `None` if missing, an error if it isn't one.
fn hll_at<'a>(s: &'a mut dyn Keys, key: &[u8]) -> Result<Option<&'a mut Vec<u8>>, Frame> {
    match lookup(s, key, Value::as_vec_mut)? {
        Some(v) if !hll::is_valid(v) => Err(Frame::error(hll::NOT_HLL)),
        found => Ok(found),
    }
}

fn corrupt(e: &'static str) -> Frame {
    Frame::error(e)
}

/// `PFADD key [element ...]`
pub(super) fn pfadd(s: &mut dyn Keys, a: &Args) -> Frame {
    let created = match tri!(hll_at(s, &a[1])) {
        Some(_) => false,
        None => {
            s.set(a[1].clone(), Entry::new(Value::Str(hll::new().into())));
            true
        }
    };
    let v = tri!(hll_at(s, &a[1])).expect("just ensured");
    match hll::add(v, &a[2..]) {
        Ok(changed) => {
            let changed = created || changed;
            if changed {
                notify::event(STRING, "pfadd", &a[1]);
            }
            Frame::Integer(changed as i64)
        }
        Err(e) => corrupt(e),
    }
}

/// `PFCOUNT key [key ...]`: one key uses (and refreshes) its cached count;
/// several are merged first.
pub(super) fn pfcount(s: &mut dyn Keys, a: &Args) -> Frame {
    if a.len() == 2 {
        return match tri!(hll_at(s, &a[1])) {
            None => Frame::Integer(0),
            Some(v) => match hll::count(v) {
                Ok(n) => Frame::Integer(n as i64),
                Err(e) => corrupt(e),
            },
        };
    }
    let mut acc = vec![0u8; hll::REGISTERS];
    for key in &a[1..] {
        if let Some(v) = tri!(hll_at(s, key)) {
            if let Err(e) = hll::merge_into(&mut acc, v) {
                return corrupt(e);
            }
        }
    }
    Frame::Integer(hll::estimate(&acc) as i64)
}

/// `PFMERGE destkey [sourcekey ...]`: the destination's own registers are
/// part of the union.
pub(super) fn pfmerge(s: &mut dyn Keys, a: &Args) -> Frame {
    let mut acc = vec![0u8; hll::REGISTERS];
    let mut dense = false;
    for key in &a[1..] {
        if let Some(v) = tri!(hll_at(s, key)) {
            dense |= hll::is_dense(v);
            if let Err(e) = hll::merge_into(&mut acc, v) {
                return corrupt(e);
            }
        } else {
            note_if_missing(s, key);
        }
    }
    if tri!(hll_at(s, &a[1])).is_none() {
        s.set(a[1].clone(), Entry::new(Value::Str(hll::new().into())));
    }
    let v = tri!(hll_at(s, &a[1])).expect("just ensured");
    match hll::store_registers(v, &acc, dense) {
        Ok(()) => {
            notify::event(STRING, "pfadd", &a[1]);
            Frame::ok()
        }
        Err(e) => corrupt(e),
    }
}
