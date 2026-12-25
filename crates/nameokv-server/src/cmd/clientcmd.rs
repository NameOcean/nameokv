//! `CLIENT` and its subcommands.

use std::sync::atomic::Ordering;
use std::time::Duration;

use nameokv_protocol::Frame;

use super::{Args, Outcome, introspect, parse_i64};
use crate::clients::{ClientInfo, PauseMode};
use crate::db::{Db, Keyspace};
use crate::pubsub::Client;

const HELP: &[&str] = &[
    "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "GETNAME",
    "    Return the name of the current connection.",
    "GETREDIR",
    "    Return the client ID we are redirecting to when tracking is enabled.",
    "ID",
    "    Return the ID of the current connection.",
    "INFO",
    "    Return information about the current client connection.",
    "KILL <ip:port>",
    "    Kill connection made from <ip:port>.",
    "KILL <option> <value> [<option> <value> [...]]",
    "    Kill connections. Options are:",
    "    * ADDR (<ip:port>|<unixsocket>:0)",
    "      Kill connections made from the specified address",
    "    * LADDR (<ip:port>|<unixsocket>:0)",
    "      Kill connections made to specified local address",
    "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
    "      Kill connections by type.",
    "    * USER <username>",
    "      Kill connections authenticated by <username>.",
    "    * SKIPME (YES|NO)",
    "      Skip killing current connection (default: yes).",
    "    * ID <client-id>",
    "      Kill connections by client id.",
    "    * MAXAGE <maxage>",
    "      Kill connections older than the specified age.",
    "LIST [options ...]",
    "    Return information about client connections. Options:",
    "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
    "      Return clients of specified type.",
    "UNPAUSE",
    "    Stop the current client pause, resuming traffic.",
    "PAUSE <timeout> [WRITE|ALL]",
    "    Suspend all, or just write, clients for <timeout> milliseconds.",
    "SETNAME <name>",
    "    Assign the name <name> to the current connection.",
    "SETINFO <option> <value>",
    "    Set client meta attr. Options are:",
    "    * LIB-NAME: the client lib name.",
    "    * LIB-VER: the client lib version.",
    "UNBLOCK <clientid> [TIMEOUT|ERROR]",
    "    Unblock the specified blocked client.",
    "NO-EVICT (ON|OFF)",
    "    Protect current client connection from eviction.",
    "NO-TOUCH (ON|OFF)",
    "    Will not touch LRU/LFU stats when this mode is on.",
    "HELP",
    "    Print this help.",
];

fn syntax() -> Frame {
    Frame::error("ERR syntax error")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Normal,
    Master,
    Replica,
    PubSub,
}

fn kind(raw: &[u8]) -> Result<Kind, Frame> {
    match raw.to_ascii_lowercase().as_slice() {
        b"normal" => Ok(Kind::Normal),
        b"master" => Ok(Kind::Master),
        b"slave" | b"replica" => Ok(Kind::Replica),
        b"pubsub" => Ok(Kind::PubSub),
        _ => Err(Frame::error(format!(
            "ERR Unknown client type '{}'",
            String::from_utf8_lossy(raw)
        ))),
    }
}

fn is_kind(c: &ClientInfo, k: Kind) -> bool {
    match k {
        Kind::Normal => !c.is_pubsub(),
        Kind::PubSub => c.is_pubsub(),
        Kind::Master | Kind::Replica => false,
    }
}

fn on_off(raw: &[u8]) -> Option<bool> {
    match raw.to_ascii_lowercase().as_slice() {
        b"on" => Some(true),
        b"off" => Some(false),
        _ => None,
    }
}

/// Library names and versions are single printable words.
fn valid_lib(v: &[u8]) -> bool {
    v.iter().all(|&b| (b'!'..=b'~').contains(&b))
}

/// `ks` is the keyspace when the caller already holds it (inside `EXEC`).
pub(super) fn client(a: &Args, db: &Db, client: &mut Client, ks: Option<&mut Keyspace>) -> Outcome {
    if let Err(e) = introspect::subcommand("client", a) {
        return Outcome::Reply(e);
    }
    let sub = a[1].to_ascii_lowercase();
    let hub = db.hub();
    let reply = match sub.as_slice() {
        b"id" => Frame::Integer(client.id as i64),
        b"getname" => client.info.name().map_or(Frame::Null, Frame::Bulk),
        b"setname" => {
            if !super::auth::valid_name(&a[2]) {
                return Outcome::Reply(super::auth::invalid_name());
            }
            client
                .info
                .set_name((!a[2].is_empty()).then(|| a[2].clone()));
            Frame::ok()
        }
        b"getredir" => Frame::Integer(-1),
        b"help" => Frame::Array(HELP.iter().map(|l| Frame::Simple((*l).into())).collect()),
        b"info" => {
            super::note_client_state(
                client,
                introspect::slot(b"CLIENT", a),
                crate::clients::now_ms(),
            );
            Frame::Verbatim(format!("{}\n", client.info.line()).into_bytes())
        }
        b"list" => {
            super::note_client_state(
                client,
                introspect::slot(b"CLIENT", a),
                crate::clients::now_ms(),
            );
            list(a, hub)
        }
        b"kill" => {
            let (reply, killed_self) = kill(a, client, hub, db.persistence().live.acl());
            if killed_self {
                return Outcome::Close(reply);
            }
            reply
        }
        b"setinfo" => {
            let value = &a[3];
            let attr = a[2].to_ascii_lowercase();
            let what = match attr.as_slice() {
                b"lib-name" => "lib-name",
                b"lib-ver" => "lib-ver",
                _ => {
                    return Outcome::Reply(Frame::error(format!(
                        "ERR Unrecognized option '{}'",
                        String::from_utf8_lossy(&a[2])
                    )));
                }
            };
            if !valid_lib(value) {
                return Outcome::Reply(Frame::error(format!(
                    "ERR {what} cannot contain spaces, newlines or special characters."
                )));
            }
            let v = Some(value.clone());
            if what == "lib-name" {
                client.info.set_lib(v, None);
            } else {
                client.info.set_lib(None, v);
            }
            Frame::ok()
        }
        b"no-evict" | b"no-touch" => match on_off(&a[2]) {
            Some(on) => {
                let flag = if sub == b"no-evict" {
                    &client.info.no_evict
                } else {
                    &client.info.no_touch
                };
                flag.store(on, Ordering::Relaxed);
                Frame::ok()
            }
            None => syntax(),
        },
        b"pause" => {
            let ms = match parse_i64(&a[2]) {
                Some(ms) if ms < 0 => {
                    return Outcome::Reply(Frame::error("ERR timeout is negative"));
                }
                Some(ms) => ms as u64,
                None => {
                    return Outcome::Reply(Frame::error(
                        "ERR timeout is not an integer or out of range",
                    ));
                }
            };
            let mode = match a.get(3).map(|m| m.to_ascii_uppercase()).as_deref() {
                None | Some(b"ALL") => PauseMode::All,
                Some(b"WRITE") => PauseMode::Write,
                Some(_) => {
                    return Outcome::Reply(Frame::error(
                        "ERR CLIENT PAUSE mode must be WRITE or ALL",
                    ));
                }
            };
            if a.len() > 4 {
                return Outcome::Reply(syntax());
            }
            if hub.upgrade.is_active() {
                return Outcome::Reply(Frame::error(UPGRADING));
            }
            hub.clients.pause(Duration::from_millis(ms), mode);
            Frame::ok()
        }
        b"unpause" => {
            // The upgrade's pause keeps the data still while it moves.
            if hub.upgrade.is_active() {
                return Outcome::Reply(Frame::error(UPGRADING));
            }
            hub.clients.unpause();
            Frame::ok()
        }
        b"unblock" => unblock(a, db, ks),
        _ => Frame::ok(),
    };
    Outcome::Reply(reply)
}

const UPGRADING: &str = "ERR an upgrade in place is under way; try again in a moment";

fn list(a: &Args, hub: &crate::pubsub::Hub) -> Frame {
    let mut want_kind = None;
    let mut ids: Option<Vec<u64>> = None;
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"TYPE" if i + 1 < a.len() => {
                match kind(&a[i + 1]) {
                    Ok(k) => want_kind = Some(k),
                    Err(e) => return e,
                }
                i += 2;
            }
            b"ID" if i + 1 < a.len() => {
                let mut list = Vec::new();
                for raw in &a[i + 1..] {
                    match parse_i64(raw) {
                        Some(id) if id > 0 => list.push(id as u64),
                        _ => return Frame::error("ERR Invalid client ID"),
                    }
                }
                ids = Some(list);
                i = a.len();
            }
            _ => return syntax(),
        }
    }
    let mut out = String::new();
    for c in hub.clients.all() {
        if want_kind.is_some_and(|k| !is_kind(&c, k)) {
            continue;
        }
        if ids.as_ref().is_some_and(|ids| !ids.contains(&c.id)) {
            continue;
        }
        out.push_str(&c.line());
        out.push('\n');
    }
    Frame::Verbatim(out.into_bytes())
}

/// `CLIENT KILL`; also says whether the caller killed itself.
fn kill(a: &Args, me: &Client, hub: &crate::pubsub::Hub, acl: &crate::acl::Acl) -> (Frame, bool) {
    // Old form: CLIENT KILL ip:port.
    if a.len() == 3 {
        let target = String::from_utf8_lossy(&a[2]);
        return match hub.clients.all().into_iter().find(|c| c.addr == target) {
            Some(c) => {
                c.kill();
                (Frame::ok(), c.id == me.id)
            }
            None => (Frame::error("ERR No such client"), false),
        };
    }
    if a.len() % 2 != 0 {
        return (syntax(), false);
    }
    let mut id = None;
    let mut want_kind = None;
    let mut user = None;
    let mut addr = None;
    let mut laddr = None;
    let mut skip_me = true;
    let mut max_age = None;
    for pair in a[2..].chunks(2) {
        let value = &pair[1];
        match pair[0].to_ascii_uppercase().as_slice() {
            b"ID" => match parse_i64(value) {
                Some(n) if n > 0 => id = Some(n as u64),
                _ => {
                    return (
                        Frame::error("ERR client-id should be greater than 0"),
                        false,
                    );
                }
            },
            b"TYPE" => match kind(value) {
                Ok(k) => want_kind = Some(k),
                Err(e) => return (e, false),
            },
            b"USER" => match acl.get(value) {
                Some(u) => user = Some(u),
                None => {
                    return (
                        Frame::error(format!(
                            "ERR No such user '{}'",
                            String::from_utf8_lossy(value)
                        )),
                        false,
                    );
                }
            },
            b"ADDR" => addr = Some(String::from_utf8_lossy(value).into_owned()),
            b"LADDR" => laddr = Some(String::from_utf8_lossy(value).into_owned()),
            b"SKIPME" => match value.to_ascii_lowercase().as_slice() {
                b"yes" => skip_me = true,
                b"no" => skip_me = false,
                _ => return (syntax(), false),
            },
            b"MAXAGE" => match parse_i64(value) {
                Some(n) if n > 0 => max_age = Some(n as u64),
                Some(_) => return (Frame::error("ERR maxage should be greater than 0"), false),
                None => {
                    return (
                        Frame::error("ERR value is not an integer or out of range"),
                        false,
                    );
                }
            },
            _ => return (syntax(), false),
        }
    }
    let mut killed = 0;
    let mut killed_self = false;
    for c in hub.clients.all() {
        let matches = user
            .as_ref()
            .is_none_or(|u| std::sync::Arc::ptr_eq(&c.user(), u))
            && id.is_none_or(|id| c.id == id)
            && want_kind.is_none_or(|k| is_kind(&c, k))
            && addr.as_ref().is_none_or(|a| c.addr == *a)
            && laddr.as_ref().is_none_or(|a| c.laddr == *a)
            && max_age.is_none_or(|age| c.age_secs() >= age)
            && !(skip_me && c.id == me.id);
        if matches {
            c.kill();
            killed += 1;
            killed_self |= c.id == me.id;
        }
    }
    (Frame::Integer(killed), killed_self)
}

/// `CLIENT UNBLOCK id [TIMEOUT|ERROR]`.
fn unblock(a: &Args, db: &Db, ks: Option<&mut Keyspace>) -> Frame {
    let Some(id) = parse_i64(&a[2]) else {
        return Frame::error("ERR value is not an integer or out of range");
    };
    let error = match a.get(3).map(|r| r.to_ascii_uppercase()).as_deref() {
        None | Some(b"TIMEOUT") => false,
        Some(b"ERROR") => true,
        Some(_) => return Frame::error("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
    };
    if a.len() > 4 {
        return syntax();
    }
    let Some(target) = u64::try_from(id)
        .ok()
        .and_then(|id| db.hub().clients.get(id))
    else {
        return Frame::Integer(0);
    };
    let wid = target.waiter.load(Ordering::Relaxed);
    if wid == 0 {
        return Frame::Integer(0);
    }
    let removed = match ks {
        Some(ks) => ks.remove_waiter(wid),
        None => db.lock().remove_waiter(wid),
    };
    let Some(waiter) = removed else {
        return Frame::Integer(0);
    };
    let reply = if error {
        Frame::error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
    } else {
        super::blocking::timeout_reply(&waiter.args[0])
    };
    let _ = waiter.tx.send(reply);
    Frame::Integer(1)
}
