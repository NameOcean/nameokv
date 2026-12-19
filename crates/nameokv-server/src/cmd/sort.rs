//! `SORT` and `SORT_RO`: the elements of a list, set or sorted set, sorted
//! as numbers or strings, optionally by other keys (`BY`), with values of
//! other keys in their place (`GET`), and stored as a list (`STORE`).

use std::cmp::Ordering;

use nameokv_protocol::Frame;

use super::{Args, delete, parse_f64, parse_i64, replace, syntax_error, wrong_type};
use crate::db::{Entry, Keys, Value};
use crate::notify;

struct Options<'a> {
    desc: bool,
    alpha: bool,
    /// `LIMIT offset count`.
    limit: Option<(i64, i64)>,
    by: Option<&'a [u8]>,
    /// A `BY` pattern without `*`: keep the elements' own order.
    dont_sort: bool,
    get: Vec<&'a [u8]>,
    store: Option<&'a [u8]>,
}

fn parse(a: &Args, read_only: bool) -> Result<Options<'_>, Frame> {
    let mut o = Options {
        desc: false,
        alpha: false,
        limit: None,
        by: None,
        dont_sort: false,
        get: Vec::new(),
        store: None,
    };
    let mut j = 2;
    while j < a.len() {
        let left = a.len() - j - 1;
        let word = a[j].to_ascii_uppercase();
        match word.as_slice() {
            b"ASC" => o.desc = false,
            b"DESC" => o.desc = true,
            b"ALPHA" => o.alpha = true,
            b"LIMIT" if left >= 2 => {
                let (Some(start), Some(count)) = (parse_i64(&a[j + 1]), parse_i64(&a[j + 2]))
                else {
                    return Err(super::not_integer());
                };
                o.limit = Some((start, count));
                j += 2;
            }
            b"STORE" if left >= 1 && !read_only => {
                o.store = Some(&a[j + 1]);
                j += 1;
            }
            b"BY" if left >= 1 => {
                o.by = Some(&a[j + 1]);
                // Once set, as upstream: a later BY with a `*` doesn't undo it.
                if !a[j + 1].contains(&b'*') {
                    o.dont_sort = true;
                }
                j += 1;
            }
            b"GET" if left >= 1 => {
                o.get.push(&a[j + 1]);
                j += 1;
            }
            _ => return Err(syntax_error()),
        }
        j += 1;
    }
    Ok(o)
}

/// What `pattern` points to for `element`: the element itself for `#`,
/// else the string at the key made by putting the element in place of the
/// first `*`, or the field after `->` of the hash there. `None` when the
/// pattern has no `*`, or the key or field is missing or of another type.
fn lookup_pattern(s: &mut dyn Keys, pattern: &[u8], element: &[u8]) -> Option<Vec<u8>> {
    if pattern == b"#" {
        return Some(element.to_vec());
    }
    let star = pattern.iter().position(|&b| b == b'*')?;
    let arrow = pattern[star + 1..]
        .windows(2)
        .position(|w| w == b"->")
        .map(|i| star + 1 + i)
        .filter(|&i| i + 2 < pattern.len());
    let key_end = arrow.unwrap_or(pattern.len());
    let mut key = Vec::with_capacity(key_end + element.len());
    key.extend_from_slice(&pattern[..star]);
    key.extend_from_slice(element);
    key.extend_from_slice(&pattern[star + 1..key_end]);
    match arrow {
        Some(i) => {
            let field = &pattern[i + 2..];
            super::hash::expire_fields(s, &key);
            match &s.get(&key)?.value {
                Value::Hash(h) => h.get(field).map(<[u8]>::to_vec),
                _ => None,
            }
        }
        None => match &s.get(&key)?.value {
            Value::Str(v) => Some(v.to_vec()),
            _ => None,
        },
    }
}

/// The elements of the value at `key`, and whether it is a set. Kept in
/// their order (`dont_sort`), a list's or sorted set's come reversed for
/// `desc`.
fn elements(
    s: &mut dyn Keys,
    key: &[u8],
    dont_sort: bool,
    desc: bool,
) -> Result<(Vec<Vec<u8>>, bool), Frame> {
    let Some(entry) = s.get(key) else {
        return Ok((Vec::new(), false));
    };
    let mut out: Vec<Vec<u8>> = match &entry.value {
        Value::List(l) => l.iter().cloned().collect(),
        Value::Set(set) => set.iter().map(|m| m.to_vec()).collect(),
        Value::ZSet(z) => z.iter().map(|(m, _)| m.to_vec()).collect(),
        _ => return Err(wrong_type()),
    };
    // Kept in their order, lists and sorted sets honour DESC.
    let ordered = matches!(entry.value, Value::List(_) | Value::ZSet(_));
    if dont_sort && desc && ordered {
        out.reverse();
    }
    Ok((out, matches!(entry.value, Value::Set(_))))
}

/// How one element sorts.
enum Weight {
    Score(f64),
    Text(Option<Vec<u8>>),
    /// Alphabetic without `BY`: the element itself.
    Own,
}

/// `SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC |
/// DESC] [ALPHA] [STORE destination]`, and `SORT_RO` without `STORE`.
pub(super) fn sort(s: &mut dyn Keys, a: &Args, read_only: bool) -> Frame {
    // Every key it reads counts as a read (hits, misses, `keymiss`), as
    // upstream's, also when SORT stores.
    let flags = crate::stats::flags();
    crate::stats::count_reads(true);
    let reply = run(s, a, read_only);
    crate::stats::set_flags(flags);
    reply
}

fn run(s: &mut dyn Keys, a: &Args, read_only: bool) -> Frame {
    let mut o = tri!(parse(a, read_only));
    let (mut items, is_set) = tri!(elements(s, &a[1], o.dont_sort, o.desc));
    // A set has no order of its own: sorted alphabetically instead, so
    // the result doesn't depend on how it is stored (upstream does this
    // for STORE and scripts).
    if o.dont_sort && is_set {
        o.dont_sort = false;
        o.alpha = true;
        o.by = None;
    }
    let len = items.len() as i64;
    let (mut start, mut end) = match o.limit {
        Some((start, count)) => {
            let start = start.max(0);
            let end = if count < 0 {
                len - 1
            } else {
                start.saturating_add(count) - 1
            };
            (start, end)
        }
        None => (0, len - 1),
    };
    if start >= len {
        start = len - 1;
        end = len - 2;
    }
    end = end.min(len - 1);

    if !o.dont_sort {
        let mut weighted = Vec::with_capacity(items.len());
        for item in items {
            let weight = match (o.by, o.alpha) {
                (Some(by), true) => Weight::Text(lookup_pattern(s, by, &item)),
                (None, true) => Weight::Own,
                (by, false) => {
                    let raw = match by {
                        Some(by) => lookup_pattern(s, by, &item),
                        None => Some(item.clone()),
                    };
                    let score = match raw {
                        None => 0.0,
                        Some(raw) => match parse_score(&raw) {
                            Some(v) => v,
                            None => {
                                return Frame::error(
                                    "ERR One or more scores can't be converted into double",
                                );
                            }
                        },
                    };
                    Weight::Score(score)
                }
            };
            weighted.push((item, weight));
        }
        weighted.sort_by(|(x, wx), (y, wy)| {
            let cmp = match (wx, wy) {
                (Weight::Score(p), Weight::Score(q)) => p
                    .partial_cmp(q)
                    .unwrap_or(Ordering::Equal)
                    // Equal scores: by the elements, so the order is defined.
                    .then_with(|| x.cmp(y)),
                (Weight::Text(p), Weight::Text(q)) => p.cmp(q),
                _ => x.cmp(y),
            };
            if o.desc { cmp.reverse() } else { cmp }
        });
        items = weighted.into_iter().map(|(item, _)| item).collect();
    }

    let picked = if start <= end {
        &items[start as usize..=end as usize]
    } else {
        &[][..]
    };
    let mut out: Vec<Option<Vec<u8>>> = Vec::new();
    for item in picked {
        if o.get.is_empty() {
            out.push(Some(item.clone()));
        }
        for pattern in &o.get {
            out.push(lookup_pattern(s, pattern, item));
        }
    }
    match o.store {
        None => Frame::Array(
            out.into_iter()
                .map(|v| v.map_or(Frame::Null, Frame::Bulk))
                .collect(),
        ),
        Some(dest) => {
            let n = out.len();
            if n == 0 {
                delete(s, dest);
            } else {
                // A missing value is stored as an empty string.
                let list = out.into_iter().map(Option::unwrap_or_default).collect();
                let entry = Entry::new(Value::List(Box::new(list)));
                replace(s, dest, entry, notify::LIST, "sortstore");
            }
            Frame::Integer(n as i64)
        }
    }
}

/// A sort weight: the whole value a double (no spaces), not NaN.
fn parse_score(raw: &[u8]) -> Option<f64> {
    parse_f64(raw)
}
