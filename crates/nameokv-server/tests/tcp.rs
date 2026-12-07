//! End-to-end tests over a real TCP socket.

use nameokv_server::{Db, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Db::new()));
    TcpStream::connect(addr).await.unwrap()
}

async fn roundtrip(conn: &mut TcpStream, send: &[u8], expect: &[u8]) {
    conn.write_all(send).await.unwrap();
    let mut got = vec![0u8; expect.len()];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(expect)
    );
}

#[tokio::test]
async fn set_get_over_tcp() {
    let mut conn = start().await;
    roundtrip(
        &mut conn,
        b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n",
        b"+OK\r\n",
    )
    .await;
    roundtrip(
        &mut conn,
        b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n",
        b"$5\r\nworld\r\n",
    )
    .await;
}

#[tokio::test]
async fn pipelined_and_split_writes() {
    let mut conn = start().await;
    // Three commands in one write, the last one split mid-frame.
    conn.write_all(b"*1\r\n$4\r\nPING\r\nINCR n\r\n*2\r\n$4\r\nIN")
        .await
        .unwrap();
    conn.write_all(b"CR\r\n$1\r\nn\r\n").await.unwrap();
    let expect = b"+PONG\r\n:1\r\n:2\r\n";
    let mut got = vec![0u8; expect.len()];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(got, expect);
}

#[tokio::test]
async fn quit_closes_connection() {
    let mut conn = start().await;
    roundtrip(&mut conn, b"QUIT\r\n", b"+OK\r\n").await;
    let mut rest = Vec::new();
    conn.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn pubsub_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Db::new()));
    let mut sub = TcpStream::connect(addr).await.unwrap();
    let mut publisher = TcpStream::connect(addr).await.unwrap();

    roundtrip(
        &mut sub,
        b"SUBSCRIBE news\r\n",
        b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n",
    )
    .await;
    roundtrip(&mut publisher, b"PUBLISH news hello\r\n", b":1\r\n").await;

    // The subscriber gets the message without sending anything.
    let expect = b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n";
    let mut got = vec![0u8; expect.len()];
    tokio::time::timeout(std::time::Duration::from_secs(2), sub.read_exact(&mut got))
        .await
        .expect("message delivered")
        .unwrap();
    assert_eq!(got, expect);

    // Disconnecting unsubscribes.
    drop(sub);
    for _ in 0..50 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        publisher
            .write_all(b"PUBLISH news again\r\n")
            .await
            .unwrap();
        let mut reply = [0u8; 4];
        publisher.read_exact(&mut reply).await.unwrap();
        if &reply == b":0\r\n" {
            return;
        }
    }
    panic!("subscription survived disconnect");
}
