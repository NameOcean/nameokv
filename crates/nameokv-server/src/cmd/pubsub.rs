use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use super::{Args, Outcome, bulk_array, syntax_error, wrong_args};
use crate::pubsub::{Client, Hub};

/// Commands a RESP2 connection in subscriber mode may still run; a RESP3
/// connection may run anything, since pushes can't be confused with
/// replies there.
pub(super) const ALLOWED_WHILE_SUBSCRIBED: &[&[u8]] = &[
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"PING",
    b"QUIT",
    b"RESET",
];

pub(super) fn not_allowed_while_subscribed(name: &[u8]) -> Frame {
    Frame::error(format!(
        "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
        String::from_utf8_lossy(name).to_lowercase()
    ))
}

fn confirmation(kind: &str, target: Option<&[u8]>, count: usize) -> Frame {
    Frame::Push(vec![
        Frame::bulk(kind),
        target.map_or(Frame::Null, Frame::bulk),
        Frame::Integer(count as i64),
    ])
}

/// `SUBSCRIBE` / `PSUBSCRIBE`: one confirmation per channel or pattern.
pub(super) fn subscribe(client: &mut Client, a: &Args, patterns: bool) -> Outcome {
    if a.len() < 2 {
        return Outcome::Reply(wrong_args(&a[0]));
    }
    let kind = if patterns { "psubscribe" } else { "subscribe" };
    let replies = a[1..]
        .iter()
        .map(|target| {
            if patterns {
                client.psubscribe(target);
            } else {
                client.subscribe(target);
            }
            confirmation(kind, Some(target), client.subscription_count())
        })
        .collect();
    Outcome::Replies(replies)
}

/// `UNSUBSCRIBE` / `PUNSUBSCRIBE` with no arguments drop every subscription
/// of that kind; with none to drop, a single confirmation with a nil target.
pub(super) fn unsubscribe(client: &mut Client, a: &Args, patterns: bool) -> Outcome {
    let kind = if patterns {
        "punsubscribe"
    } else {
        "unsubscribe"
    };
    let targets = if a.len() > 1 {
        a[1..].to_vec()
    } else if patterns {
        client.subscribed_patterns()
    } else {
        client.subscribed_channels()
    };
    if targets.is_empty() {
        return Outcome::Reply(confirmation(kind, None, client.subscription_count()));
    }
    let replies = targets
        .iter()
        .map(|target| {
            if patterns {
                client.punsubscribe(target);
            } else {
                client.unsubscribe(target);
            }
            confirmation(kind, Some(target), client.subscription_count())
        })
        .collect();
    Outcome::Replies(replies)
}

pub(super) fn publish(hub: &Hub, a: &Args) -> Frame {
    Frame::Integer(hub.publish(&a[1], &a[2]) as i64)
}

/// `PUBSUB CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT`
pub(super) fn pubsub(hub: &Hub, a: &Args) -> Frame {
    match a[1].to_ascii_uppercase().as_slice() {
        b"CHANNELS" if a.len() <= 3 => bulk_array(hub.channels(a.get(2).map(Vec::as_slice))),
        b"NUMSUB" => Frame::Array(
            a[2..]
                .iter()
                .flat_map(|ch| {
                    [
                        Frame::Bulk(ch.clone()),
                        Frame::Integer(hub.subscriber_count(ch) as i64),
                    ]
                })
                .collect(),
        ),
        b"NUMPAT" if a.len() == 2 => Frame::Integer(hub.pattern_count() as i64),
        b"CHANNELS" | b"NUMPAT" => wrong_args(b"pubsub"),
        _ => syntax_error(),
    }
}

/// `PING` while subscribed replies with a push-style array.
pub(super) fn ping_subscribed(a: &Args) -> Frame {
    Frame::Array(vec![
        Frame::bulk("pong"),
        Frame::Bulk(a.get(1).cloned().unwrap_or_default()),
    ])
}

/// `RESET`: drop all subscriptions and return to normal mode.
pub(super) fn reset(client: &mut Client) -> Frame {
    for channel in client.subscribed_channels() {
        client.unsubscribe(&channel);
    }
    for pattern in client.subscribed_patterns() {
        client.punsubscribe(&pattern);
    }
    client.db = 0;
    client.info.resp3.store(false, Ordering::Relaxed);
    Frame::Simple("RESET".into())
}
