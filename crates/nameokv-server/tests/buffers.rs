//! A connection gives back the room a large request or reply took, once
//! it is done with it (the counting allocator measures this whole test
//! process, so this file holds a single test).

use std::time::Duration;

use nameokv_server::alloc::{Counting, used_memory};
use nameokv_server::{Db, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[global_allocator]
static ALLOC: Counting = Counting;

const VALUE: usize = 8 * 1024 * 1024;

/// Sends one command and reads `len` bytes of reply.
async fn call(conn: &mut TcpStream, cmd: &[u8], len: usize) {
    conn.write_all(cmd).await.unwrap();
    let mut got = vec![0u8; len];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut got))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_release_large_buffers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Db::new()));
    let mut conns = Vec::new();
    for _ in 0..10 {
        let mut c = TcpStream::connect(addr).await.unwrap();
        call(&mut c, b"PING\r\n", 7).await;
        conns.push(c);
    }
    let before = used_memory();

    // One big SET, then every connection reads the value back.
    let mut set = format!("*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n${VALUE}\r\n").into_bytes();
    set.extend(std::iter::repeat_n(b'x', VALUE));
    set.extend_from_slice(b"\r\n");
    call(&mut conns[0], &set, 5).await;
    let reply = format!("${VALUE}\r\n").len() + VALUE + 2;
    for c in &mut conns {
        call(c, b"GET big\r\n", reply).await;
    }
    call(&mut conns[0], b"DEL big\r\n", 4).await;
    for c in &mut conns {
        call(c, b"PING\r\n", 7).await;
    }
    drop(set);

    // Without giving the room back, each connection would keep about
    // VALUE bytes: 80 MB here.
    let after = used_memory();
    assert!(
        after < before + 4 * 1024 * 1024,
        "connections kept {} bytes after the big value was gone",
        after.saturating_sub(before)
    );
}
