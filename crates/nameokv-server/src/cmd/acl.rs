//! The `ACL` command, and the check of every command against its user's
//! rules (see [`crate::acl`]).

use std::sync::Arc;

use nameokv_protocol::Frame;

use super::{Args, introspect, multi, parse_i64, table, wrong_args};
use crate::acl::{self, READ, Reason, Rules, Selector, User, WRITE};
use crate::db::Db;
use crate::pubsub::{Client, Hub};

const HELP: &[&str] = &[
    "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CAT [<category>]",
    "    List all commands that belong to <category>, or all command categories",
    "    when no category is specified.",
    "DELUSER <username> [<username> ...]",
    "    Delete a list of users.",
    "DRYRUN <username> <command> [<arg> ...]",
    "    Returns whether the user can execute the given command without executing the command.",
    "GETUSER <username>",
    "    Get the user's details.",
    "GENPASS [<bits>]",
    "    Generate a secure 256-bit user password. The optional `bits` argument can",
    "    be used to specify a different size.",
    "LIST",
    "    Show users details in config file format.",
    "LOAD",
    "    Reload users from the ACL file.",
    "LOG [<count> | RESET]",
    "    Show the ACL log entries.",
    "SAVE",
    "    Save the current config to the ACL file.",
    "SETUSER <username> <attribute> [<attribute> ...]",
    "    Create or modify a user with the specified attributes.",
    "USERS",
    "    List all the registered usernames.",
    "WHOAMI",
    "    Return the current connection username.",
    "HELP",
    "    Print this help.",
];

/// The command categories, as `ACL CAT` lists them.
pub(super) const CATEGORIES: &[&str] = &[
    "keyspace",
    "read",
    "write",
    "set",
    "sortedset",
    "list",
    "hash",
    "string",
    "bitmap",
    "hyperloglog",
    "geo",
    "stream",
    "pubsub",
    "admin",
    "fast",
    "slow",
    "blocking",
    "dangerous",
    "connection",
    "transaction",
    "scripting",
];

const NO_FILE: &str = "ERR This NameoKV instance is not configured to use an ACL file. You may \
    want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming \
    you have a configuration file set) in order to store users in the configuration file.";

/// Why a command was denied.
enum Denied {
    /// For lack of a permission: which kind, and the argument (0: the
    /// command itself).
    Permission(Reason, usize),
    /// `SORT` with this option reads keys the check can't know, so it
    /// needs every key to be readable.
    SortOption(&'static str),
}

impl Denied {
    /// Of the denials of several selectors, the one that got furthest is
    /// reported.
    fn rank(&self) -> (u8, usize) {
        match self {
            Denied::Permission(Reason::Command, i) => (0, *i),
            Denied::Permission(Reason::Key, i) => (1, *i),
            Denied::Permission(_, i) => (2, *i),
            Denied::SortOption(_) => (3, 0),
        }
    }
}

/// The key arguments of a call and what it does with each.
fn for_each_key_access(slot: usize, a: &Args, mut f: impl FnMut(usize, u8)) {
    let m = introspect::slot_meta(slot);
    let has = |from: usize, words: &[&[u8]]| {
        a.iter()
            .skip(from)
            .any(|o| words.iter().any(|w| o.eq_ignore_ascii_case(w)))
    };
    // Commands whose options decide.
    let varying = match m.name {
        "set" if !has(3, &[b"GET"]) => Some(WRITE),
        "bitfield" if !has(2, &[b"SET", b"INCRBY"]) => Some(READ),
        _ => None,
    };
    let mut nth = 0;
    introspect::for_each_key(m, a, |i| {
        let access = varying.unwrap_or_else(|| {
            let last = m.access.len().saturating_sub(1);
            // Without a key spec: as if it did everything.
            m.access.get(nth.min(last)).copied().unwrap_or(READ | WRITE)
        });
        nth += 1;
        f(i, access);
    });
    // The destination is the argument after STORE. Where the word could
    // also be another option's value, whatever follows it counts too: that
    // can deny too much, never too little.
    let store: &[&[u8]] = match m.name {
        "sort" => &[b"STORE"],
        "georadius" | "georadiusbymember" => &[b"STORE", b"STOREDIST"],
        _ => return,
    };
    for i in 3..a.len() {
        if store.iter().any(|w| a[i - 1].eq_ignore_ascii_case(w)) {
            f(i, WRITE);
        }
    }
}

/// Checks a call against one selector.
fn check_selector(s: &Selector, slot: usize, a: &Args) -> Result<(), Denied> {
    let m = introspect::slot_meta(slot);
    if !m.flags.contains(&"no_auth") && !s.allows_command(slot, a) {
        return Err(Denied::Permission(Reason::Command, 0));
    }
    if !s.all_keys {
        let mut denied = None;
        for_each_key_access(slot, a, |i, access| {
            if denied.is_none() && a.get(i).is_some_and(|k| !s.allows_key(k, access)) {
                denied = Some(i);
            }
        });
        if let Some(i) = denied {
            return Err(Denied::Permission(Reason::Key, i));
        }
    }
    if !s.all_channels {
        let (channels, is_pattern) = match m.name {
            "publish" => (1..2, false),
            "subscribe" => (1..a.len(), false),
            "psubscribe" => (1..a.len(), true),
            _ => (0..0, false),
        };
        for i in channels {
            if a.get(i).is_some_and(|c| !s.allows_channel(c, is_pattern)) {
                return Err(Denied::Permission(Reason::Channel, i));
            }
        }
    }
    if matches!(m.name, "sort" | "sort_ro") && !s.reads_all_keys() {
        for i in 2..a.len().saturating_sub(1) {
            if a[i].eq_ignore_ascii_case(b"BY") && a[i + 1].contains(&b'*') {
                return Err(Denied::SortOption("BY"));
            }
            if a[i].eq_ignore_ascii_case(b"GET") {
                return Err(Denied::SortOption("GET"));
            }
        }
    }
    Ok(())
}

/// Checks a call of the command in `slot` against a user's rules.
fn check(rules: &Rules, slot: usize, a: &Args) -> Result<(), Denied> {
    let mut worst: Option<Denied> = None;
    for s in &rules.selectors {
        match check_selector(s, slot, a) {
            Ok(()) => return Ok(()),
            Err(d) => {
                if worst.as_ref().is_none_or(|w| d.rank() > w.rank()) {
                    worst = Some(d);
                }
            }
        }
    }
    Err(worst.unwrap_or(Denied::Permission(Reason::Command, 0)))
}

/// The message for a denial, naming the key or channel if `verbose`.
fn message(reason: Reason, user: &User, slot: usize, object: &[u8], verbose: bool) -> String {
    let name = String::from_utf8_lossy(&user.name);
    let what = match reason {
        Reason::Command | Reason::Auth => {
            return format!(
                "User {name} has no permissions to run the '{}' command",
                introspect::slot_meta(slot).name
            );
        }
        Reason::Key => "key",
        Reason::Channel => "channel",
    };
    if verbose {
        format!(
            "User {name} has no permissions to access the '{}' {what}",
            String::from_utf8_lossy(object)
        )
    } else {
        format!("No permissions to access a {what}")
    }
}

/// Where a command was denied.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Context {
    TopLevel,
    /// When `EXEC` ran it: it was allowed when it was queued.
    Multi,
    Script,
}

/// Checks a call against its client's user: the error if it is denied
/// (which is then logged and counted). Not for unrestricted users.
#[cold]
pub(super) fn refuse(
    index: usize,
    a: &Args,
    db: &Db,
    client: &Client,
    context: Context,
) -> Option<String> {
    // The connection may have become another user's meanwhile (AUTH in a
    // transaction).
    let user = &client.user;
    let slot = introspect::slot_or_container(index, a);
    let denied = check(&user.rules(), slot, a).err()?;
    let (reason, at) = match denied {
        Denied::Permission(reason, at) => (reason, at),
        Denied::SortOption(option) => {
            return Some(format!(
                "ERR {option} option of SORT denied due to insufficient ACL permissions."
            ));
        }
    };
    let object: &[u8] = if reason == Reason::Command {
        introspect::slot_meta(slot).name.as_bytes()
    } else {
        &a[at]
    };
    let logged_as = match context {
        Context::TopLevel => "toplevel",
        Context::Multi => "multi",
        Context::Script => "lua",
    };
    db.persistence().live.acl().log_denial(
        reason,
        logged_as,
        object,
        &user.name,
        client.info.line(),
    );
    Some(match context {
        Context::TopLevel => format!("NOPERM {}", message(reason, user, slot, object, false)),
        Context::Script => format!(
            "ERR ACL failure in script: {}",
            message(reason, user, slot, object, false)
        ),
        Context::Multi => format!(
            "NOPERM ACLs rules changed between the moment the transaction was accumulated and \
             the EXEC call. This command is no longer allowed for the following reason: {}",
            match reason {
                Reason::Command | Reason::Auth =>
                    "no permission to execute the command or subcommand",
                Reason::Key => "no permission to touch the specified keys",
                Reason::Channel => "no permission to access one of the channels used as arguments",
            }
        ),
    })
}

/// The reply for a command a restricted user sends and may not run, or
/// that is malformed (reported first, as in the reference server). What
/// this lets through, the user may run.
#[cold]
pub(super) fn enforce(
    name: &[u8],
    index: usize,
    a: &Args,
    db: &Db,
    client: &mut Client,
) -> Option<Frame> {
    let (min, max) = table::arity_of(name)?;
    if a.len() < min || a.len() > max {
        if client.tx.queued.is_some() && !multi::RUN_WHILE_QUEUING.contains(&name) {
            client.tx.failed = true;
        }
        return Some(wrong_args(&a[0]));
    }
    // An unknown subcommand.
    if introspect::slot_at(index, a).is_none() {
        if let Err(e) = introspect::subcommand(introspect::meta_at(index).name, a) {
            return Some(e);
        }
    }
    let e = refuse(index, a, db, client, Context::TopLevel)?;
    if name == b"EXEC" {
        multi::clear(db, client);
        return Some(Frame::Error(format!(
            "EXECABORT Transaction discarded because of: {e}"
        )));
    }
    if client.tx.queued.is_some() {
        client.tx.failed = true;
    }
    Some(Frame::Error(e))
}

/// `redis.acl_check_cmd`: whether the user may run a call, or the error
/// for one that makes no sense.
pub(super) fn allowed(user: &User, a: &Args) -> Result<bool, String> {
    let index = a
        .first()
        .and_then(|name| introspect::command_index(name))
        .ok_or("ERR Invalid command passed to redis.acl_check_cmd()")?;
    let slot = introspect::slot_or_container(index, a);
    Ok(user.is_unrestricted() || check(&user.rules(), slot, a).is_ok())
}

/// Makes `client` act as `user`.
pub(super) fn become_user(client: &mut Client, user: Arc<User>) {
    client.info.set_user(Arc::clone(&user));
    client.user = user;
}

/// Closes the connections of `user` with a subscription they may no
/// longer have.
fn close_revoked_subscribers(hub: &Hub, user: &Arc<User>) {
    let rules = user.rules();
    let allows =
        |c: &[u8], pattern: bool| rules.selectors.iter().any(|s| s.allows_channel(c, pattern));
    for c in hub.clients.all() {
        if !Arc::ptr_eq(&c.user(), user) {
            continue;
        }
        let (channels, patterns) = hub.subscriptions_of(c.id);
        if channels.iter().any(|ch| !allows(ch, false)) || patterns.iter().any(|p| !allows(p, true))
        {
            c.kill();
        }
    }
}

/// Closes every connection of a user that is gone.
fn close_connections(hub: &Hub, user: &Arc<User>) {
    for c in hub.clients.all() {
        if Arc::ptr_eq(&c.user(), user) {
            c.kill();
        }
    }
}

fn selector_fields(s: &Selector) -> Vec<Frame> {
    vec![
        Frame::bulk("commands"),
        Frame::bulk(s.describe_commands()),
        Frame::bulk("keys"),
        Frame::Bulk(s.describe_keys()),
        Frame::bulk("channels"),
        Frame::Bulk(s.describe_channels()),
    ]
}

fn getuser(rules: &Rules) -> Frame {
    let mut out = vec![
        Frame::bulk("flags"),
        Frame::Set(rules.flags().into_iter().map(Frame::bulk).collect()),
        Frame::bulk("passwords"),
        Frame::Array(
            rules
                .passwords
                .iter()
                .map(|p| Frame::bulk(p.as_bytes()))
                .collect(),
        ),
    ];
    out.extend(selector_fields(&rules.selectors[0]));
    out.push(Frame::bulk("selectors"));
    out.push(Frame::Array(
        rules.selectors[1..]
            .iter()
            .map(|s| Frame::Map(selector_fields(s)))
            .collect(),
    ));
    Frame::Map(out)
}

fn log(a: &Args, acl: &acl::Acl) -> Frame {
    let count = match a.get(2) {
        None => 10,
        Some(v) if v.eq_ignore_ascii_case(b"RESET") => {
            acl.clear_log();
            return Frame::ok();
        }
        Some(v) => match parse_i64(v) {
            Some(n) => n.max(0) as usize,
            None => return Frame::error("ERR value is not an integer or out of range"),
        },
    };
    let now = acl::unix_ms();
    let entry = |d: acl::Denial| {
        let ms = |t: u64| Frame::Integer(t as i64);
        let fields = [
            ("count", Frame::Integer(d.count as i64)),
            ("reason", Frame::bulk(d.reason.as_str())),
            ("context", Frame::bulk(d.context)),
            ("object", Frame::Bulk(d.object)),
            ("username", Frame::Bulk(d.username)),
            (
                "age-seconds",
                Frame::Double(now.saturating_sub(d.created_ms) as f64 / 1000.0),
            ),
            ("client-info", Frame::bulk(d.client)),
            ("entry-id", ms(d.id)),
            ("timestamp-created", ms(d.created_ms)),
            ("timestamp-last-updated", ms(d.updated_ms)),
        ];
        Frame::Map(
            fields
                .into_iter()
                .flat_map(|(k, v)| [Frame::bulk(k), v])
                .collect(),
        )
    };
    Frame::Array(acl.denials(count).into_iter().map(entry).collect())
}

fn dryrun(a: &Args, acl: &acl::Acl) -> Frame {
    let Some(user) = acl.get(&a[2]) else {
        return Frame::error(format!(
            "ERR User '{}' not found",
            String::from_utf8_lossy(&a[2])
        ));
    };
    let line = &a[3..];
    let Some(index) = introspect::command_index(&line[0]) else {
        return Frame::error(format!(
            "ERR Command '{}' not found",
            String::from_utf8_lossy(&line[0])
        ));
    };
    let slot = introspect::slot_or_container(index, line);
    if !introspect::arity_ok(introspect::slot_meta(slot), line.len()) {
        return Frame::error(format!(
            "ERR wrong number of arguments for '{}' command",
            introspect::slot_meta(slot).name
        ));
    }
    match check(&user.rules(), slot, line) {
        Ok(()) => Frame::ok(),
        Err(Denied::Permission(reason, at)) => {
            Frame::bulk(message(reason, &user, slot, &line[at], true))
        }
        Err(Denied::SortOption(option)) => Frame::bulk(format!(
            "{option} option of SORT denied due to insufficient ACL permissions."
        )),
    }
}

pub(super) fn acl(a: &Args, db: &Db, client: &Client) -> Frame {
    if let Err(e) = introspect::subcommand("acl", a) {
        return e;
    }
    let p = db.persistence();
    let acl = p.live.acl();
    let hub = db.hub();
    let error = |e: String| Frame::Error(format!("ERR {e}").replace(['\r', '\n'], " "));
    let names = |v: Vec<Vec<u8>>| Frame::Array(v.into_iter().map(Frame::Bulk).collect());
    let sub = a[1].to_ascii_lowercase();
    match (sub.as_slice(), a.len()) {
        (b"whoami", _) => Frame::Bulk(client.user.name.clone()),
        (b"users", _) => names(acl.all().iter().map(|u| u.name.clone()).collect()),
        (b"list", _) => names(acl.list()),
        (b"getuser", _) => acl.get(&a[2]).map_or(Frame::Null, |u| getuser(&u.rules())),
        (b"setuser", _) => {
            if !acl::valid_user_name(&a[2]) {
                return Frame::error("ERR Usernames can't contain spaces or null characters");
            }
            match acl.set_user(&a[2], &a[3..]) {
                Ok(user) => {
                    close_revoked_subscribers(hub, &user);
                    Frame::ok()
                }
                Err(e) => error(e),
            }
        }
        (b"deluser", _) => {
            if a[2..].iter().any(|n| n == acl::DEFAULT_USER) {
                return Frame::error("ERR The 'default' user cannot be removed");
            }
            let mut removed = 0;
            for user in a[2..].iter().filter_map(|n| acl.remove(n)) {
                close_connections(hub, &user);
                removed += 1;
            }
            Frame::Integer(removed)
        }
        (b"cat", 2) => Frame::Array(CATEGORIES.iter().map(|c| Frame::bulk(*c)).collect()),
        (b"cat", 3) => {
            let category = String::from_utf8_lossy(&a[2]).to_ascii_lowercase();
            match introspect::slots_in_category(&category) {
                Some(slots) => Frame::Array(
                    slots
                        .into_iter()
                        .map(|s| Frame::bulk(introspect::slot_meta(s).name))
                        .collect(),
                ),
                None => Frame::error(format!(
                    "ERR Unknown category '{}'",
                    String::from_utf8_lossy(&a[2])
                )),
            }
        }
        (b"genpass", 2 | 3) => {
            let bits = match a.get(2).map(|raw| parse_i64(raw)) {
                None => 256,
                Some(Some(n)) if (1..=4096).contains(&n) => n as usize,
                Some(Some(_)) => {
                    return Frame::error(
                        "ERR ACL GENPASS argument must be the number of bits for the output \
                         password, a positive number up to 4096",
                    );
                }
                Some(None) => {
                    return Frame::error("ERR value is not an integer or out of range");
                }
            };
            acl::random_hex(bits).map_or_else(
                || Frame::error("ERR the system's random number source failed"),
                Frame::bulk,
            )
        }
        (b"log", 2 | 3) => log(a, acl),
        (b"dryrun", _) => dryrun(a, acl),
        (b"save", _) => match &p.config.aclfile {
            None => Frame::error(NO_FILE),
            Some(path) => match acl.save(path) {
                Ok(()) => Frame::ok(),
                Err(e) => {
                    eprintln!("ACL SAVE: could not write {}: {e}", path.display());
                    Frame::error(
                        "ERR There was an error trying to save the ACLs. Please check the \
                         server logs for more information",
                    )
                }
            },
        },
        (b"load", _) => match &p.config.aclfile {
            None => Frame::error(NO_FILE),
            Some(path) => match acl::read_file(path, acl.all_channels()) {
                Ok(users) => {
                    for user in acl.replace(users, p.live.requirepass().as_deref()) {
                        close_connections(hub, &user);
                    }
                    for user in acl.all() {
                        close_revoked_subscribers(hub, &user);
                    }
                    Frame::ok()
                }
                Err(e) => error(e),
            },
        },
        (b"help", _) => Frame::Array(HELP.iter().map(|l| Frame::Simple((*l).into())).collect()),
        _ => Frame::error(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try ACL HELP.",
            String::from_utf8_lossy(&a[1])
        )),
    }
}

/// Whether the check sees the keys an `XREAD` / `XREADGROUP` call reads.
#[cfg(test)]
pub(super) fn stream_keys_agree(a: &Args) -> bool {
    let mut seen = Vec::new();
    let index = introspect::command_index(&a[0]).expect("a command");
    for_each_key_access(introspect::slot_or_container(index, a), a, |i, _| {
        seen.push(a[i].clone())
    });
    super::stream::parse_read(a).is_ok_and(|r| r.keys(a) == seen.as_slice())
}
