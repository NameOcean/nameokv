//! `maxmemory` end to end, with the counting allocator measuring this
//! whole test process (so this file holds a single test).

use std::time::Duration;

use nameokv_server::alloc::{Counting, used_memory};
use nameokv_server::evict::Policy;
use nameokv_server::{Config, Db, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[global_allocator]
static ALLOC: Counting = Counting;

async fn command(conn: &mut TcpStream, line: &str) -> String {
    conn.write_all(format!("{line}\r\n").as_bytes())
        .await
        .unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    let n = tokio::time::timeout(Duration::from_secs(5), conn.read(&mut buf))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

fn info_field(info: &str, field: &str) -> u64 {
    info.lines()
        .find_map(|l| l.strip_prefix(&format!("{field}:")))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn evicts_to_stay_under_maxmemory() {
    let limit = used_memory() as u64 + 4 * 1024 * 1024;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = Config {
        maxmemory: limit,
        maxmemory_policy: Policy::AllKeysLru,
        ..Config::in_memory()
    };
    tokio::spawn(serve(listener, Db::with_config(cfg)));
    let mut c = TcpStream::connect(addr).await.unwrap();

    // ~8 MB of values into a 4 MB budget.
    let value = "v".repeat(400);
    for i in 0..20_000 {
        assert_eq!(
            command(&mut c, &format!("SET key:{i} {value}")).await,
            "+OK\r\n"
        );
    }
    let info = command(&mut c, "INFO").await;
    assert!(info_field(&info, "evicted_keys") > 5_000, "{info}");
    assert!(
        info_field(&info, "used_memory") <= limit + 512 * 1024,
        "{info}"
    );
    let kept: u64 = command(&mut c, "DBSIZE").await[1..].trim().parse().unwrap();
    assert!(kept > 2_000 && kept < 15_000, "{kept}");
    // The most recent writes survive.
    assert_eq!(command(&mut c, "EXISTS key:19999").await, ":1\r\n");
}
