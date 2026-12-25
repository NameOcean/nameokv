//! Authentication: `AUTH`, `HELLO ... AUTH`, and the check that keeps
//! unauthenticated clients out when a password is set. What a user may do
//! once in is checked in `cmd/acl.rs`.

use nameokv_protocol::Frame;

use super::{Args, syntax_error, table, unknown_command, wrong_args};
use crate::VERSION;
use crate::acl::{DEFAULT_USER, Reason};
use crate::config::Live;
use crate::pubsub::Client;

/// Commands an unauthenticated client may run.
pub(super) const NO_AUTH: &[&[u8]] = &[b"AUTH", b"HELLO", b"QUIT", b"RESET"];

fn wrongpass() -> Frame {
    Frame::error("WRONGPASS invalid username-password pair or user is disabled.")
}

/// The reply for a command an unauthenticated client may not run. As in
/// the reference server, unknown commands and wrong argument counts are
/// reported first.
pub(super) fn refuse(name: &[u8], a: &Args) -> Frame {
    match table::arity_of(name) {
        None => unknown_command(a),
        Some((min, max)) if a.len() < min || a.len() > max => wrong_args(&a[0]),
        Some(_) => Frame::error("NOAUTH Authentication required."),
    }
}

/// Makes `client` act as `user` if `pass` is one of theirs; otherwise the
/// attempt is logged, with `command` as typed.
fn log_in(client: &mut Client, live: &Live, command: &[u8], user: &[u8], pass: &[u8]) -> bool {
    match live.acl().authenticate(user, pass) {
        Some(user) => {
            super::acl::become_user(client, user);
            client.authenticated = true;
            true
        }
        None => {
            let info = client.info.line();
            live.acl()
                .log_denial(Reason::Auth, "toplevel", command, user, info);
            false
        }
    }
}

/// Makes `client` the default user, as a new connection is.
pub fn become_default(client: &mut Client, live: &Live) {
    super::acl::become_user(client, live.acl().default_user().clone());
    client.authenticated = starts_authenticated(live);
}

/// Whether a new connection starts authenticated.
pub fn starts_authenticated(live: &Live) -> bool {
    let rules = live.acl().default_user().rules();
    rules.enabled && rules.nopass
}

/// `AUTH [username] password`.
pub(super) fn auth(client: &mut Client, live: &Live, a: &Args) -> Frame {
    let (user, pass) = match a {
        [_, pass] => {
            if !live.has_password() {
                return Frame::error(
                    "ERR AUTH <password> called without any password configured for the \
                     default user. Are you sure your configuration is correct?",
                );
            }
            (DEFAULT_USER, pass)
        }
        [_, user, pass] => (user.as_slice(), pass),
        _ => return syntax_error(),
    };
    if log_in(client, live, &a[0], user, pass) {
        Frame::ok()
    } else {
        wrongpass()
    }
}

/// Client names may not contain spaces or special characters.
pub(super) fn valid_name(name: &[u8]) -> bool {
    name.iter().all(|&b| (b'!'..=b'~').contains(&b))
}

pub(super) fn invalid_name() -> Frame {
    Frame::error("ERR Client names cannot contain spaces, newlines or special characters.")
}

/// `HELLO [protover [AUTH username password] [SETNAME name]]`: switches
/// the connection to RESP2 or RESP3 and describes the server.
pub(super) fn hello(client: &mut Client, live: &Live, a: &Args) -> Frame {
    let mut proto = if client.resp3() { 3 } else { 2 };
    if let Some(raw) = a.get(1) {
        proto = match std::str::from_utf8(raw)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(v) => v,
            None => return Frame::error("ERR Protocol version is not an integer or out of range"),
        };
        if !(2..=3).contains(&proto) {
            return Frame::error("NOPROTO unsupported protocol version");
        }
    }
    let mut creds = None;
    let mut name = None;
    let mut i = 2;
    while i < a.len() {
        let more = a.len() - 1 - i;
        let opt = a[i].to_ascii_uppercase();
        if opt == b"AUTH" && more >= 2 {
            creds = Some((&a[i + 1], &a[i + 2]));
            i += 3;
        } else if opt == b"SETNAME" && more >= 1 {
            name = Some(&a[i + 1]);
            i += 2;
        } else {
            return Frame::error(format!(
                "ERR Syntax error in HELLO option '{}'",
                String::from_utf8_lossy(&a[i])
            ));
        }
    }
    if let Some((user, pass)) = creds {
        if !log_in(client, live, &a[0], user, pass) {
            return wrongpass();
        }
    }
    if !client.authenticated {
        return Frame::error(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the \
             HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and \
             select the RESP protocol version at the same time",
        );
    }
    if let Some(name) = name {
        if !valid_name(name) {
            return invalid_name();
        }
        client
            .info
            .set_name((!name.is_empty()).then(|| name.clone()));
    }
    client
        .info
        .resp3
        .store(proto == 3, std::sync::atomic::Ordering::Relaxed);
    let field = |k: &str, v: Frame| [Frame::bulk(k.as_bytes()), v];
    Frame::Map(
        [
            field("server", Frame::bulk("nameokv")),
            field("version", Frame::bulk(VERSION)),
            field("proto", Frame::Integer(proto)),
            field("id", Frame::Integer(client.id as i64)),
            field("mode", Frame::bulk("standalone")),
            field("role", Frame::bulk("master")),
            field("modules", Frame::Array(vec![])),
        ]
        .into_iter()
        .flatten()
        .collect(),
    )
}
