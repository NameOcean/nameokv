//! `COMMAND` and `TIME`, and the command lookup the statistics use.

use std::sync::OnceLock;

use nameokv_protocol::Frame;

use super::meta::{ABSENT, META, Meta};
use super::{Args, bulk_array};

/// The metadata of a top-level command (any case).
pub fn find(name: &[u8]) -> Option<&'static Meta> {
    index(name).map(|i| &META[i])
}

/// Position in [`META`] of a top-level command (any case), without
/// allocating: this runs for every command.
fn index(name: &[u8]) -> Option<usize> {
    META.binary_search_by(|m| {
        m.name
            .as_bytes()
            .iter()
            .copied()
            .cmp(name.iter().map(u8::to_ascii_lowercase))
    })
    .ok()
}

/// The metadata of `container|sub`, or of a top-level command.
fn find_full(name: &[u8]) -> Option<&'static Meta> {
    let lower = String::from_utf8_lossy(name).to_ascii_lowercase();
    match lower.split_once('|') {
        Some((top, _)) => find(top.as_bytes())?.subs.iter().find(|s| s.name == lower),
        None => find(lower.as_bytes()),
    }
}

/// The metadata of the subcommand in `a` of the container command
/// `container` (lowercase), after checking it exists and its arity; or the
/// error to reply.
pub(super) fn subcommand(container: &str, a: &Args) -> Result<&'static Meta, Frame> {
    if a.len() < 2 {
        return Err(Frame::error(format!(
            "ERR wrong number of arguments for '{container}' command"
        )));
    }
    let full = format!(
        "{container}|{}",
        String::from_utf8_lossy(&a[1]).to_lowercase()
    );
    let Some(meta) =
        find(container.as_bytes()).and_then(|m| m.subs.iter().find(|s| s.name == full))
    else {
        return Err(Frame::error(format!(
            "ERR unknown subcommand '{}'. Try {} HELP.",
            String::from_utf8_lossy(&a[1]),
            container.to_uppercase()
        )));
    };
    if !arity_ok(meta, a.len()) {
        return Err(Frame::error(format!(
            "ERR wrong number of arguments for '{full}' command"
        )));
    }
    Ok(meta)
}

/// Position of each top-level command's first slot in the statistics
/// array: the command itself, then its subcommands.
fn offsets() -> &'static [usize] {
    static OFFSETS: OnceLock<Vec<usize>> = OnceLock::new();
    OFFSETS.get_or_init(|| {
        let mut at = 0;
        META.iter()
            .map(|m| {
                let here = at;
                at += 1 + m.subs.len();
                here
            })
            .collect()
    })
}

/// Number of statistics slots ([`slot`] values are below this).
pub fn slots() -> usize {
    META.iter().map(|m| 1 + m.subs.len()).sum()
}

/// The statistics slot of a call, by its name and arguments: the
/// subcommand's own slot for container commands. `None` for unknown
/// commands (and unknown subcommands, which count as the container).
pub fn slot(name: &[u8], a: &Args) -> Option<usize> {
    let i = command_index(name)?;
    let base = offsets()[i];
    let m = &META[i];
    if !m.subs.is_empty() {
        if let Some(sub) = a.get(1) {
            let sub = sub.to_ascii_lowercase();
            if let Some(j) = m
                .subs
                .iter()
                .position(|s| s.name.as_bytes().get(m.name.len() + 1..) == Some(sub.as_slice()))
            {
                return Some(base + 1 + j);
            }
        }
    }
    Some(base)
}

/// The uppercase name of the top-level command at `index`
/// ([`command_index`]), precomputed: commands match on it, and making it
/// from the typed name would allocate for every command.
pub(super) fn upper_name(index: usize) -> &'static [u8] {
    static UPPER: OnceLock<Vec<Vec<u8>>> = OnceLock::new();
    &UPPER.get_or_init(|| {
        META.iter()
            .map(|m| m.name.to_ascii_uppercase().into_bytes())
            .collect()
    })[index]
}

/// [`slot`] for a command already found at `index`, except that an
/// unknown subcommand of a container command gives `None` (it is refused
/// before it runs, so it isn't counted); a container named alone keeps
/// its own slot.
pub(super) fn slot_at(index: usize, a: &Args) -> Option<usize> {
    let base = offsets()[index];
    let m = &META[index];
    if m.subs.is_empty() {
        return Some(base);
    }
    let Some(sub) = a.get(1) else {
        return Some(base);
    };
    let sub = sub.to_ascii_lowercase();
    m.subs
        .iter()
        .position(|s| s.name.as_bytes().get(m.name.len() + 1..) == Some(sub.as_slice()))
        .map(|j| base + 1 + j)
}

/// Position in [`META`] of a top-level command (any case).
pub(super) fn command_index(name: &[u8]) -> Option<usize> {
    // Pipelines mostly repeat a few commands (a script's EVALSHA and the
    // commands it calls): remember the last few lookups.
    const WAYS: usize = 4;
    /// (name, index) pairs, and the one to replace next.
    type Recent = ([(Vec<u8>, usize); WAYS], usize);
    thread_local! {
        static LAST: std::cell::RefCell<Recent> = const {
            std::cell::RefCell::new((
                [(Vec::new(), 0), (Vec::new(), 0), (Vec::new(), 0), (Vec::new(), 0)],
                0,
            ))
        };
    }
    LAST.with(|last| {
        let mut last = last.borrow_mut();
        if let Some((_, i)) = last.0.iter().find(|(n, _)| n.as_slice() == name) {
            return Some(*i);
        }
        let i = index(name)?;
        let slot = last.1;
        last.1 = (slot + 1) % WAYS;
        let entry = &mut last.0[slot];
        entry.0.clear();
        entry.0.extend_from_slice(name);
        entry.1 = i;
        Some(i)
    })
}

/// The metadata at a [`command_index`].
pub(super) fn meta_at(i: usize) -> &'static Meta {
    &META[i]
}

/// Number of top-level commands.
pub(super) fn commands() -> usize {
    META.len()
}

/// [`slot_flags`] bit: a read-only command.
pub const READONLY: u8 = 1;
/// [`slot_flags`] bit: never goes to the slow log.
pub const SKIP_SLOWLOG: u8 = 2;

/// The flags of a statistics slot that every call checks, precomputed.
pub fn slot_flags(slot: usize) -> u8 {
    static FLAGS: OnceLock<Vec<u8>> = OnceLock::new();
    FLAGS.get_or_init(|| {
        (0..slots())
            .map(|s| {
                let f = slot_meta(s).flags;
                (f.contains(&"readonly") as u8 * READONLY)
                    | (f.contains(&"skip_slowlog") as u8 * SKIP_SLOWLOG)
            })
            .collect()
    })[slot]
}

/// Counts keyspace hits and misses from here on if `name` is a read-only
/// command: for the commands inside `EXEC`.
pub fn count_reads(name: &[u8]) {
    let read_only = command_index(name).is_some_and(|i| slot_flags(offsets()[i]) & READONLY != 0);
    crate::stats::count_reads(read_only);
}

/// The metadata behind a statistics slot.
pub fn slot_meta(slot: usize) -> &'static Meta {
    let offsets = offsets();
    let i = offsets.partition_point(|&o| o <= slot) - 1;
    match slot - offsets[i] {
        0 => &META[i],
        j => &META[i].subs[j - 1],
    }
}

fn statuses(items: &[&str]) -> Frame {
    Frame::Array(items.iter().map(|s| Frame::Simple((*s).into())).collect())
}

fn info_frame(m: &Meta) -> Frame {
    Frame::Array(vec![
        Frame::bulk(m.name),
        Frame::Integer(m.arity),
        statuses(m.flags),
        Frame::Integer(m.keys.0),
        Frame::Integer(m.keys.1),
        Frame::Integer(m.keys.2),
        statuses(m.acl),
        Frame::Array(m.tips.iter().map(|t| Frame::bulk(*t)).collect()),
        Frame::Array(vec![]),
        Frame::Array(m.subs.iter().map(info_frame).collect()),
    ])
}

fn docs_frame(m: &Meta) -> Frame {
    let mut fields = vec![Frame::bulk("group"), Frame::bulk(m.group)];
    if !m.subs.is_empty() {
        let mut subs = Vec::new();
        for s in m.subs {
            subs.push(Frame::bulk(s.name));
            subs.push(docs_frame(s));
        }
        fields.push(Frame::bulk("subcommands"));
        fields.push(Frame::Map(subs));
    }
    Frame::Map(fields)
}

/// [`slot_at`], with the container's own slot for an unknown subcommand.
pub(super) fn slot_or_container(index: usize, a: &Args) -> usize {
    slot_at(index, a).unwrap_or(offsets()[index])
}

/// The slots an ACL rule about `name` (lowercase) covers: a command with
/// its subcommands, or one subcommand.
pub fn slots_of(name: &str) -> Option<std::ops::Range<usize>> {
    let top = name.split('|').next()?;
    let i = index(top.as_bytes())?;
    let (base, m) = (offsets()[i], &META[i]);
    if top == name {
        return Some(base..base + 1 + m.subs.len());
    }
    let j = m.subs.iter().position(|s| s.name == name)?;
    Some(base + 1 + j..base + 2 + j)
}

/// The slots of the commands and subcommands in an ACL category (without
/// the `@`), if there is such a category.
pub fn slots_in_category(category: &str) -> Option<Vec<usize>> {
    if !super::acl::CATEGORIES.contains(&category) {
        return None;
    }
    let tag = format!("@{category}");
    Some(
        (0..slots())
            .filter(|&s| slot_meta(s).acl.contains(&tag.as_str()))
            .collect(),
    )
}

/// Whether `name` (lowercase) is a command only the reference server has.
pub fn is_absent(name: &str) -> bool {
    ABSENT.binary_search(&name).is_ok()
}

/// Where the keys start in a call of `XREAD` / `XREADGROUP`: after the
/// `STREAMS` that ends the options (a group or consumer may have that
/// name too).
fn streams_at(a: &Args) -> Option<usize> {
    let mut i = 1;
    while let Some(word) = a.get(i) {
        i += match word.to_ascii_uppercase().as_slice() {
            b"STREAMS" => return Some(i + 1),
            b"COUNT" | b"BLOCK" => 2,
            b"GROUP" => 3,
            b"NOACK" => 1,
            _ => return None,
        };
    }
    None
}

/// The key arguments of a full command line `a` (name first).
fn keys_of(m: &Meta, a: &Args) -> Vec<usize> {
    let mut out = Vec::new();
    for_each_key(m, a, |i| out.push(i));
    out
}

/// Calls `f` with the position of each key argument of a call to `m`.
pub(super) fn for_each_key(m: &Meta, a: &Args, mut f: impl FnMut(usize)) {
    let n = a.len() as i64;
    // Commands whose keys are counted by a numkeys argument.
    let numkeys_at = match m.name {
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" => Some(2),
        "lmpop" | "zmpop" | "zunion" | "zinter" | "zdiff" | "zintercard" | "sintercard" => Some(1),
        "blmpop" | "bzmpop" => Some(2),
        // The destination key comes first.
        "zunionstore" | "zinterstore" | "zdiffstore" => Some(2),
        _ => None,
    };
    // MSETEX numkeys key value [key value ...]: every other argument.
    if m.name == "msetex" {
        let count = a
            .get(1)
            .and_then(|c| std::str::from_utf8(c).ok()?.parse::<usize>().ok())
            .unwrap_or(0);
        (2..a.len().min(count.saturating_mul(2).saturating_add(2)))
            .step_by(2)
            .for_each(f);
        return;
    }
    // XREAD: the keys are the first half of what follows STREAMS.
    if m.name == "xread" || m.name == "xreadgroup" {
        if let Some(first) = streams_at(a) {
            (first..first + (a.len() - first) / 2).for_each(f);
        }
        return;
    }
    if let Some(at) = numkeys_at {
        let count = a
            .get(at)
            .and_then(|c| std::str::from_utf8(c).ok()?.parse::<usize>().ok())
            .unwrap_or(0);
        let first = at + 1;
        if m.name.ends_with("store") {
            f(1);
        }
        (first..(first + count).min(a.len())).for_each(f);
        return;
    }
    let (first, last, step) = m.keys;
    if first <= 0 || step <= 0 {
        return;
    }
    let last = if last < 0 { n + last } else { last.min(n - 1) };
    (first..=last)
        .step_by(step as usize)
        .for_each(|i| f(i as usize));
}

/// The stripes (see [`crate::db::Store::lock_stripes`]) holding the keys
/// of a call, or `None` if the call isn't a known command with the right
/// number of arguments (it then takes the slow path, which reports that).
pub(super) fn stripe_mask(index: usize, a: &Args) -> Option<crate::db::StripeMask> {
    let m = &META[index];
    // Container commands (OBJECT, ...) keep their key positions per
    // subcommand; they are rare, so they take the slow path.
    if !m.subs.is_empty() || !arity_ok(m, a.len()) {
        return None;
    }
    let mut mask = crate::db::StripeMask::EMPTY;
    let mut ok = true;
    for_each_key(m, a, |i| match a.get(i) {
        Some(k) => mask.insert(crate::db::stripe_of(k)),
        None => ok = false,
    });
    ok.then_some(mask)
}

pub(super) fn arity_ok(m: &Meta, n: usize) -> bool {
    let n = n as i64;
    if m.arity >= 0 {
        n == m.arity
    } else {
        n >= -m.arity
    }
}

const HELP: &[&str] = &[
    "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "(no subcommand)",
    "    Return details about all commands.",
    "COUNT",
    "    Return the total number of commands in this server.",
    "LIST",
    "    Return a list of all commands in this server.",
    "INFO [<command-name> ...]",
    "    Return details about multiple commands.",
    "    If no command names are given, documentation details for all",
    "    commands are returned.",
    "DOCS [<command-name> ...]",
    "    Return documentation details about multiple commands.",
    "    If no command names are given, documentation details for all",
    "    commands are returned.",
    "GETKEYS <full-command>",
    "    Return the keys from a full command.",
    "GETKEYSANDFLAGS <full-command>",
    "    Return the keys and the access flags from a full command.",
    "HELP",
    "    Print this help.",
];

fn wrong_args(sub: &[u8]) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for 'command|{}' command",
        String::from_utf8_lossy(sub).to_lowercase()
    ))
}

pub(super) fn command(a: &Args) -> Frame {
    let Some(sub) = a.get(1) else {
        return Frame::Array(META.iter().map(info_frame).collect());
    };
    let upper = sub.to_ascii_uppercase();
    match upper.as_slice() {
        b"COUNT" if a.len() == 2 => Frame::Integer(META.len() as i64),
        b"HELP" if a.len() == 2 => {
            Frame::Array(HELP.iter().map(|l| Frame::Simple((*l).into())).collect())
        }
        b"INFO" => {
            if a.len() == 2 {
                return Frame::Array(META.iter().map(info_frame).collect());
            }
            Frame::Array(
                a[2..]
                    .iter()
                    .map(|n| find_full(n).map_or(Frame::NullArray, info_frame))
                    .collect(),
            )
        }
        b"DOCS" => {
            let pick: Vec<&Meta> = if a.len() == 2 {
                META.iter().collect()
            } else {
                a[2..].iter().filter_map(|n| find_full(n)).collect()
            };
            let mut out = Vec::new();
            for m in pick {
                out.push(Frame::bulk(m.name));
                out.push(docs_frame(m));
            }
            Frame::Map(out)
        }
        b"LIST" => list(a),
        b"GETKEYS" | b"GETKEYSANDFLAGS" => {
            if a.len() < 3 {
                return wrong_args(sub);
            }
            let line = &a[2..];
            let Some(mut m) = find(&line[0]) else {
                return Frame::error("ERR Invalid command specified");
            };
            if !m.subs.is_empty() {
                if let Some(s) = line.get(1).and_then(|s| {
                    let full = format!("{}|{}", m.name, String::from_utf8_lossy(s).to_lowercase());
                    m.subs.iter().find(|x| x.name == full)
                }) {
                    m = s;
                }
            }
            if !arity_ok(m, line.len()) {
                return Frame::error("ERR Invalid number of arguments specified for command");
            }
            let line = line.to_vec();
            let keys = keys_of(m, &line);
            if keys.is_empty() {
                return Frame::error("ERR The command has no key arguments");
            }
            if upper == b"GETKEYS" {
                return bulk_array(keys.iter().map(|&i| line[i].clone()));
            }
            let flags: &[&str] = if m.flags.contains(&"write") {
                &["RW", "update"]
            } else {
                &["RO", "access"]
            };
            Frame::Array(
                keys.iter()
                    .map(|&i| Frame::Array(vec![Frame::Bulk(line[i].clone()), statuses(flags)]))
                    .collect(),
            )
        }
        b"COUNT" | b"HELP" => wrong_args(sub),
        _ => Frame::error(format!(
            "ERR unknown subcommand '{}'. Try COMMAND HELP.",
            String::from_utf8_lossy(sub)
        )),
    }
}

/// `COMMAND LIST [FILTERBY MODULE name | ACLCAT category | PATTERN glob]`.
fn list(a: &Args) -> Frame {
    let all = META
        .iter()
        .flat_map(|m| std::iter::once(m).chain(m.subs.iter()));
    let keep: Box<dyn Fn(&Meta) -> bool> = match a.len() {
        2 => Box::new(|_| true),
        5 if a[2].eq_ignore_ascii_case(b"FILTERBY") => {
            let value = a[4].clone();
            match a[3].to_ascii_uppercase().as_slice() {
                b"MODULE" => Box::new(|_| false),
                b"ACLCAT" => {
                    let cat = format!("@{}", String::from_utf8_lossy(&value).to_lowercase());
                    Box::new(move |m: &Meta| m.acl.contains(&cat.as_str()))
                }
                b"PATTERN" => {
                    let pat = value.to_ascii_lowercase();
                    Box::new(move |m: &Meta| crate::glob::glob_match(&pat, m.name.as_bytes()))
                }
                _ => return Frame::error("ERR syntax error"),
            }
        }
        _ => return Frame::error("ERR syntax error"),
    };
    bulk_array(all.filter(|m| keep(m)).map(|m| m.name.as_bytes().to_vec()))
}

/// `TIME`: seconds and microseconds since the epoch.
pub(super) fn time() -> Frame {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    bulk_array([
        now.as_secs().to_string().into_bytes(),
        now.subsec_micros().to_string().into_bytes(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_is_sorted_and_covers_the_table() {
        assert!(META.windows(2).all(|w| w[0].name < w[1].name));
        assert_eq!(META.len(), super::super::table::count());
        assert!(ABSENT.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn slots_map_back_to_commands() {
        let a = |parts: &[&str]| -> Vec<Vec<u8>> {
            parts.iter().map(|p| p.as_bytes().to_vec()).collect()
        };
        let get = slot(b"GET", &a(&["GET", "k"])).unwrap();
        assert_eq!(slot_meta(get).name, "get");
        let list = slot(b"CLIENT", &a(&["CLIENT", "list"])).unwrap();
        assert_eq!(slot_meta(list).name, "client|list");
        let bad = slot(b"CLIENT", &a(&["CLIENT", "bogus"])).unwrap();
        assert_eq!(slot_meta(bad).name, "client");
        assert!(slot(b"NOPE", &a(&["NOPE"])).is_none());
        let last = slots() - 1;
        assert!(slot_meta(last).name.starts_with(META.last().unwrap().name));
    }

    #[test]
    fn finds_keys() {
        let a = |parts: &[&str]| -> Vec<Vec<u8>> {
            parts.iter().map(|p| p.as_bytes().to_vec()).collect()
        };
        let keys = |parts: &[&str]| {
            let line = a(parts);
            keys_of(find(&line[0]).unwrap(), &line)
        };
        assert_eq!(keys(&["MSET", "a", "1", "b", "2"]), [1, 3]);
        assert_eq!(keys(&["EVAL", "s", "2", "x", "y", "z"]), [3, 4]);
        assert_eq!(keys(&["BLMPOP", "0", "2", "a", "b", "LEFT"]), [3, 4]);
        assert_eq!(keys(&["DEL", "a", "b", "c"]), [1, 2, 3]);
        assert_eq!(
            keys(&["ZUNIONSTORE", "d", "2", "a", "b", "WEIGHTS", "1", "2"]),
            [1, 3, 4]
        );
        assert_eq!(keys(&["ZINTERCARD", "2", "a", "b", "LIMIT", "1"]), [2, 3]);
        assert!(keys(&["PING"]).is_empty());
        // A group and a consumer may be called "streams".
        assert_eq!(
            keys(&[
                "XREADGROUP",
                "GROUP",
                "streams",
                "STREAMS",
                "COUNT",
                "1",
                "STREAMS",
                "a",
                "b",
                ">",
                ">"
            ]),
            [7, 8]
        );
    }
}
