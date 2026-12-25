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

#[tokio::test]
async fn resp3_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Db::new()));
    let mut sub = TcpStream::connect(addr).await.unwrap();
    let mut c = TcpStream::connect(addr).await.unwrap();

    // HELLO 3 answers with a map; replies are RESP3 from then on.
    c.write_all(b"HELLO 3\r\n").await.unwrap();
    let mut head = [0u8; 4];
    c.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"%7\r\n");
    let mut rest = vec![0u8; 4096];
    let _ = tokio::time::timeout(std::time::Duration::from_millis(100), c.read(&mut rest)).await;
    roundtrip(&mut c, b"GET nope\r\n", b"_\r\n").await;
    roundtrip(&mut c, b"ZADD z 2.5 m\r\n", b":1\r\n").await;
    roundtrip(&mut c, b"ZSCORE z m\r\n", b",2.5\r\n").await;
    roundtrip(&mut c, b"HSET h a 1\r\n", b":1\r\n").await;
    roundtrip(&mut c, b"HGETALL h\r\n", b"%1\r\n$1\r\na\r\n$1\r\n1\r\n").await;

    // Pub/sub messages arrive as pushes for a RESP3 subscriber.
    sub.write_all(b"HELLO 3\r\n").await.unwrap();
    sub.read_exact(&mut head).await.unwrap();
    let _ = tokio::time::timeout(std::time::Duration::from_millis(100), sub.read(&mut rest)).await;
    roundtrip(
        &mut sub,
        b"SUBSCRIBE news\r\n",
        b">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n",
    )
    .await;
    roundtrip(&mut c, b"PUBLISH news hi\r\n", b":1\r\n").await;
    let expect = b">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n";
    let mut got = vec![0u8; expect.len()];
    tokio::time::timeout(std::time::Duration::from_secs(2), sub.read_exact(&mut got))
        .await
        .expect("message delivered")
        .unwrap();
    assert_eq!(got, expect);
    // ...and can run ordinary commands while subscribed.
    roundtrip(&mut sub, b"GET nope\r\n", b"_\r\n").await;
}

mod blocking {
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};

    use super::*;

    async fn server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, Db::new()));
        addr
    }

    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    /// Sends a command that blocks, and gives the server time to register it.
    async fn block(conn: &mut TcpStream, send: &[u8]) {
        conn.write_all(send).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    async fn expect(conn: &mut TcpStream, expect: &[u8]) {
        let mut got = vec![0u8; expect.len()];
        tokio::time::timeout(Duration::from_secs(5), conn.read_exact(&mut got))
            .await
            .expect("timed out waiting for a reply")
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&got),
            String::from_utf8_lossy(expect)
        );
    }

    #[tokio::test]
    async fn first_come_first_served_and_pipelining_resumes() {
        let addr = server().await;
        let (mut c1, mut c2, mut c3) = (
            connect(addr).await,
            connect(addr).await,
            connect(addr).await,
        );
        block(&mut c1, b"BLPOP q 0\r\nPING\r\n").await;
        block(&mut c2, b"BLPOP q 0\r\n").await;
        roundtrip(&mut c3, b"RPUSH q a b c\r\n", b":3\r\n").await;
        expect(&mut c1, b"*2\r\n$1\r\nq\r\n$1\r\na\r\n+PONG\r\n").await;
        expect(&mut c2, b"*2\r\n$1\r\nq\r\n$1\r\nb\r\n").await;
        roundtrip(&mut c3, b"LRANGE q 0 -1\r\n", b"*1\r\n$1\r\nc\r\n").await;
    }

    #[tokio::test]
    async fn timeouts_reply_null() {
        let addr = server().await;
        let mut c = connect(addr).await;
        let start = Instant::now();
        roundtrip(&mut c, b"BLPOP q 0.1\r\nPING\r\n", b"*-1\r\n+PONG\r\n").await;
        roundtrip(&mut c, b"BLMOVE a b LEFT LEFT 0.05\r\n", b"$-1\r\n").await;
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    #[tokio::test]
    async fn disconnected_waiters_are_skipped() {
        let addr = server().await;
        let mut gone = connect(addr).await;
        block(&mut gone, b"BLPOP q 0\r\n").await;
        drop(gone);
        let mut c2 = connect(addr).await;
        block(&mut c2, b"BRPOP q 0\r\n").await;
        let mut c3 = connect(addr).await;
        roundtrip(&mut c3, b"RPUSH q x\r\n", b":1\r\n").await;
        expect(&mut c2, b"*2\r\n$1\r\nq\r\n$1\r\nx\r\n").await;
        roundtrip(&mut c3, b"EXISTS q\r\n", b":0\r\n").await;
    }

    /// The server may learn of a closed or killed connection after the
    /// push that follows; the element still isn't given to it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_push_right_after_a_disconnect_is_not_lost() {
        let addr = server().await;
        let mut c = connect(addr).await;
        for i in 0..300 {
            let mut gone = Vec::new();
            for _ in 0..3 {
                let mut g = connect(addr).await;
                roundtrip(&mut g, b"CLIENT SETNAME gone\r\n", b"+OK\r\n").await;
                g.write_all(b"BLPOP q 0\r\n").await.unwrap();
                gone.push(g);
            }
            tokio::time::sleep(Duration::from_millis(3)).await;
            if i % 2 == 0 {
                drop(gone);
                roundtrip(&mut c, b"RPUSH q x\r\n", b":1\r\n").await;
            } else {
                roundtrip(
                    &mut c,
                    b"CLIENT KILL TYPE normal\r\nRPUSH q x\r\n",
                    b":3\r\n:1\r\n",
                )
                .await;
            }
            roundtrip(&mut c, b"LLEN q\r\nDEL q\r\n", b":1\r\n:1\r\n").await;
        }
    }

    #[tokio::test]
    async fn moves_chain_through_waiters() {
        let addr = server().await;
        let (mut c1, mut c2, mut c3) = (
            connect(addr).await,
            connect(addr).await,
            connect(addr).await,
        );
        block(&mut c1, b"BLMOVE a b LEFT LEFT 0\r\n").await;
        block(&mut c2, b"BRPOPLPUSH b c 0\r\n").await;
        roundtrip(&mut c3, b"RPUSH a x\r\n", b":1\r\n").await;
        expect(&mut c1, b"$1\r\nx\r\n").await;
        expect(&mut c2, b"$1\r\nx\r\n").await;
        roundtrip(&mut c3, b"LRANGE c 0 -1\r\n", b"*1\r\n$1\r\nx\r\n").await;
    }

    #[tokio::test]
    async fn sorted_set_and_transaction_wakeups() {
        let addr = server().await;
        let (mut c1, mut c2, mut c3) = (
            connect(addr).await,
            connect(addr).await,
            connect(addr).await,
        );
        block(&mut c1, b"BZPOPMIN z 0\r\n").await;
        block(&mut c2, b"BZMPOP 0 1 z MAX COUNT 2\r\n").await;
        // Both waiters are served after the whole transaction ran.
        roundtrip(
            &mut c3,
            b"MULTI\r\nZADD z 1 a 2 b 3 c\r\nZCARD z\r\nEXEC\r\n",
            b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:3\r\n:3\r\n",
        )
        .await;
        expect(&mut c1, b"*3\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\n1\r\n").await;
        expect(
            &mut c2,
            b"*2\r\n$1\r\nz\r\n*2\r\n*2\r\n$1\r\nc\r\n$1\r\n3\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n",
        )
        .await;
    }

    #[tokio::test]
    async fn waiters_wait_in_their_own_database() {
        let addr = server().await;
        let (mut c1, mut c2) = (connect(addr).await, connect(addr).await);
        roundtrip(&mut c1, b"SELECT 2\r\n", b"+OK\r\n").await;
        block(&mut c1, b"BLPOP q 0\r\n").await;
        roundtrip(
            &mut c2,
            b"RPUSH q db0\r\nSELECT 2\r\nRPUSH q db2\r\n",
            b":1\r\n+OK\r\n:1\r\n",
        )
        .await;
        expect(&mut c1, b"*2\r\n$1\r\nq\r\n$3\r\ndb2\r\n").await;
        roundtrip(&mut c2, b"SELECT 0\r\nLLEN q\r\n", b"+OK\r\n:1\r\n").await;
    }
}

mod limits {
    use std::net::SocketAddr;
    use std::time::Duration;

    use nameokv_server::Config;

    use super::*;

    async fn server(cfg: Config) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, Db::with_config(cfg)));
        addr
    }

    async fn closed(conn: &mut TcpStream) -> bool {
        let mut buf = [0u8; 1];
        matches!(
            tokio::time::timeout(Duration::from_secs(5), conn.read(&mut buf)).await,
            Ok(Ok(0))
        )
    }

    #[tokio::test]
    async fn password_over_tcp() {
        let addr = server(Config {
            requirepass: Some("s3cret".into()),
            ..Config::in_memory()
        })
        .await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut c, b"PING\r\n", b"-NOAUTH Authentication required.\r\n").await;
        roundtrip(&mut c, b"AUTH s3cret\r\nPING\r\n", b"+OK\r\n+PONG\r\n").await;
    }

    #[tokio::test]
    async fn client_limit() {
        let addr = server(Config {
            maxclients: 1,
            ..Config::in_memory()
        })
        .await;
        let mut first = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut first, b"PING\r\n", b"+PONG\r\n").await;
        let mut second = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut second, b"", b"-ERR max number of clients reached\r\n").await;
        assert!(closed(&mut second).await);
        // The slot frees up when the first client leaves.
        drop(first);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut third = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut third, b"PING\r\n", b"+PONG\r\n").await;
    }

    #[tokio::test]
    async fn idle_clients_are_closed_but_subscribers_stay() {
        let addr = server(Config {
            timeout: 1,
            ..Config::in_memory()
        })
        .await;
        let mut idle = TcpStream::connect(addr).await.unwrap();
        let mut sub = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut idle, b"PING\r\n", b"+PONG\r\n").await;
        roundtrip(
            &mut sub,
            b"SUBSCRIBE ch\r\n",
            b"*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
        )
        .await;
        assert!(closed(&mut idle).await);
        let mut publisher = TcpStream::connect(addr).await.unwrap();
        roundtrip(&mut publisher, b"PUBLISH ch hi\r\n", b":1\r\n").await;
        roundtrip(
            &mut sub,
            b"",
            b"*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nhi\r\n",
        )
        .await;
    }
}

mod scripts {
    use std::time::Duration;

    use nameokv_server::Config;

    use super::*;

    async fn read_line(conn: &mut TcpStream) -> String {
        let mut out = Vec::new();
        let mut b = [0u8; 1];
        while !out.ends_with(b"\r\n") {
            let n = tokio::time::timeout(Duration::from_secs(10), conn.read(&mut b))
                .await
                .expect("reply in time")
                .unwrap();
            assert_eq!(n, 1, "connection closed");
            out.push(b[0]);
        }
        String::from_utf8(out).unwrap()
    }

    async fn server() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(
            listener,
            Db::with_config(Config {
                busy_reply_threshold: 100,
                ..Config::in_memory()
            }),
        ));
        addr
    }

    /// A slow script makes others wait, then get BUSY; SCRIPT KILL stops it
    /// if it hasn't written, and the server carries on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn busy_and_script_kill() {
        let addr = server().await;
        let mut runner = TcpStream::connect(addr).await.unwrap();
        let mut other = TcpStream::connect(addr).await.unwrap();
        runner
            .write_all(b"*3\r\n$4\r\nEVAL\r\n$17\r\nwhile true do end\r\n$1\r\n0\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Before the threshold: waits, then BUSY once it's passed.
        other.write_all(b"PING\r\n").await.unwrap();
        let busy = read_line(&mut other).await;
        assert!(
            busy.starts_with("-BUSY NameoKV is busy running a script"),
            "{busy}"
        );
        other.write_all(b"SCRIPT KILL\r\n").await.unwrap();
        assert_eq!(read_line(&mut other).await, "+OK\r\n");
        let killed = read_line(&mut runner).await;
        assert!(
            killed.starts_with("-ERR Script killed by user with SCRIPT KILL"),
            "{killed}"
        );
        other.write_all(b"PING\r\n").await.unwrap();
        assert_eq!(read_line(&mut other).await, "+PONG\r\n");
        runner.write_all(b"PING\r\n").await.unwrap();
        assert_eq!(read_line(&mut runner).await, "+PONG\r\n");

        // A script that wrote can't be killed.
        runner
            .write_all(b"*3\r\n$4\r\nEVAL\r\n$80\r\nredis.call('SET','k','v') local t = os.clock() while os.clock() - t < 0.5 do end\r\n$1\r\n0\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        other.write_all(b"SCRIPT KILL\r\n").await.unwrap();
        let e = read_line(&mut other).await;
        assert!(e.starts_with("-UNKILLABLE"), "{e}");
        // It finishes on its own.
        assert_eq!(read_line(&mut runner).await, "$-1\r\n");
    }
}

/// Reads one reply line (up to and including CRLF).
async fn line(conn: &mut TcpStream) -> String {
    let mut out = Vec::new();
    let mut b = [0u8; 1];
    while !out.ends_with(b"\r\n") {
        if conn.read(&mut b).await.unwrap() == 0 {
            break;
        }
        out.push(b[0]);
    }
    String::from_utf8(out).unwrap()
}

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Db::new()));
    (
        TcpStream::connect(addr).await.unwrap(),
        TcpStream::connect(addr).await.unwrap(),
    )
}

async fn client_id(conn: &mut TcpStream) -> String {
    conn.write_all(b"CLIENT ID\r\n").await.unwrap();
    line(conn)
        .await
        .trim_start_matches(':')
        .trim_end()
        .to_string()
}

#[tokio::test]
async fn client_kill_closes_the_target() {
    let (mut a, mut b) = pair().await;
    let id = client_id(&mut b).await;
    roundtrip(
        &mut a,
        format!("CLIENT KILL ID {id}\r\n").as_bytes(),
        b":1\r\n",
    )
    .await;
    let mut rest = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(2), b.read_to_end(&mut rest))
        .await
        .expect("killed connection closes")
        .unwrap();
    assert!(rest.is_empty());
    // Killing yourself answers first, then closes.
    let id = client_id(&mut a).await;
    roundtrip(
        &mut a,
        format!("CLIENT KILL ID {id} SKIPME no\r\n").as_bytes(),
        b":1\r\n",
    )
    .await;
    let mut rest = Vec::new();
    a.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn client_pause_holds_writes_only() {
    let (mut a, mut b) = pair().await;
    roundtrip(&mut a, b"CLIENT PAUSE 300 WRITE\r\n", b"+OK\r\n").await;
    let started = std::time::Instant::now();
    // Reads go through at once; the write waits for the pause to end.
    roundtrip(&mut b, b"GET k\r\n", b"$-1\r\n").await;
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    roundtrip(&mut b, b"SET k v\r\n", b"+OK\r\n").await;
    assert!(started.elapsed() >= std::time::Duration::from_millis(250));
    // UNPAUSE releases waiting writes early. (Under the default ALL mode
    // UNPAUSE itself would wait, as in the reference server.)
    roundtrip(&mut a, b"CLIENT PAUSE 10000 WRITE\r\n", b"+OK\r\n").await;
    b.write_all(b"SET k w\r\n").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let released = std::time::Instant::now();
    roundtrip(&mut a, b"CLIENT UNPAUSE\r\n", b"+OK\r\n").await;
    assert_eq!(line(&mut b).await, "+OK\r\n");
    assert!(released.elapsed() < std::time::Duration::from_secs(2));
}

#[tokio::test]
async fn client_unblock_wakes_a_blocked_pop() {
    let (mut a, mut b) = pair().await;
    let id = client_id(&mut b).await;
    b.write_all(b"BLPOP list 0\r\n").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    roundtrip(
        &mut a,
        format!("CLIENT UNBLOCK {id}\r\n").as_bytes(),
        b":1\r\n",
    )
    .await;
    assert_eq!(line(&mut b).await, "*-1\r\n");
    b.write_all(b"BLPOP list 0\r\n").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    roundtrip(
        &mut a,
        format!("CLIENT UNBLOCK {id} ERROR\r\n").as_bytes(),
        b":1\r\n",
    )
    .await;
    assert_eq!(
        line(&mut b).await,
        "-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n"
    );
    // Not blocked any more.
    roundtrip(
        &mut a,
        format!("CLIENT UNBLOCK {id}\r\n").as_bytes(),
        b":0\r\n",
    )
    .await;
}

/// Clients on the unix socket and on TCP share one server; socket clients
/// run on the connection threads like TCP ones.
#[cfg(unix)]
#[tokio::test]
async fn unix_socket_next_to_tcp() {
    use std::os::unix::fs::PermissionsExt;

    use nameokv_server::Listener;
    use nameokv_server::server::bind_unix;
    use tokio::net::UnixStream;

    let dir = std::env::temp_dir().join(format!("nkv-sock-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("k.sock");
    // A socket file left behind by a server that is gone.
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    assert!(path.exists());

    let unix = bind_unix(&path, 0o770, None).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o770
    );
    // A socket that still answers is not taken over, nor a plain file.
    assert!(bind_unix(&path, 0, None).is_err());
    let plain = dir.join("plain");
    std::fs::write(&plain, "x").unwrap();
    assert!(bind_unix(&plain, 0, None).is_err());
    assert!(plain.exists());

    // unixsocketgroup: our own group, by number and by name; an unknown
    // group stops the bind before a file is made.
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: getegid has no preconditions; getgrgid's result is read
        // right away, before another call could reuse it.
        let gid = unsafe { libc::getegid() };
        let name = unsafe {
            let g = libc::getgrgid(gid);
            assert!(!g.is_null());
            std::ffi::CStr::from_ptr((*g).gr_name)
                .to_str()
                .unwrap()
                .to_owned()
        };
        for group in [gid.to_string(), name] {
            let p = dir.join("g.sock");
            let l = bind_unix(&p, 0o660, Some(&group)).unwrap();
            let meta = std::fs::metadata(&p).unwrap();
            assert_eq!(
                (meta.gid(), meta.permissions().mode() & 0o777),
                (gid, 0o660)
            );
            drop(l);
            std::fs::remove_file(&p).unwrap();
        }
        let p = dir.join("nogroup.sock");
        let err = bind_unix(&p, 0, Some("no-such-group-nkv")).unwrap_err();
        assert!(err.to_string().contains("no-such-group-nkv"), "{err}");
        assert!(!p.exists());
    }

    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    tokio::spawn(nameokv_server::serve_all(
        vec![Listener::Tcp(tcp), Listener::Unix(unix)],
        Db::new(),
        2,
    ));

    let mut sock = UnixStream::connect(&path).await.unwrap();
    let mut conn = TcpStream::connect(addr).await.unwrap();
    // Protected mode without a password: socket clients are local.
    sock.write_all(b"SET k v\r\n").await.unwrap();
    let mut got = [0u8; 5];
    sock.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"+OK\r\n");
    roundtrip(&mut conn, b"GET k\r\n", b"$1\r\nv\r\n").await;

    // CLIENT INFO as the reference server shows a socket client.
    sock.write_all(b"CLIENT INFO\r\n").await.unwrap();
    let mut info = Vec::new();
    let mut buf = [0u8; 1024];
    while !info.ends_with(b"\n\r\n") {
        let n = sock.read(&mut buf).await.unwrap();
        assert!(n > 0);
        info.extend_from_slice(&buf[..n]);
    }
    let info = String::from_utf8(info).unwrap();
    let shown = format!("{}:0", path.display());
    assert!(
        info.contains(&format!(" addr={shown} laddr={shown} ")) && info.contains(" flags=U "),
        "{info}"
    );

    // A blocked socket client is woken by a TCP one.
    sock.write_all(b"BLPOP q 5\r\n").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    roundtrip(&mut conn, b"LPUSH q x\r\n", b":1\r\n").await;
    let expect = b"*2\r\n$1\r\nq\r\n$1\r\nx\r\n";
    let mut got = vec![0u8; expect.len()];
    sock.read_exact(&mut got).await.unwrap();
    assert_eq!(got, expect);

    std::fs::remove_dir_all(&dir).unwrap();
}

/// `Ex`: a subscriber hears of a key nobody reads once its TTL passed.
#[tokio::test]
async fn expired_events_over_tcp() {
    let (mut sub, mut conn) = pair().await;
    roundtrip(
        &mut conn,
        b"CONFIG SET notify-keyspace-events Ex\r\n",
        b"+OK\r\n",
    )
    .await;
    roundtrip(
        &mut sub,
        b"SUBSCRIBE __keyevent@0__:expired\r\n",
        b"*3\r\n$9\r\nsubscribe\r\n$22\r\n__keyevent@0__:expired\r\n:1\r\n",
    )
    .await;
    roundtrip(&mut conn, b"SET session 1 PX 20\r\n", b"+OK\r\n").await;
    let expect = b"*3\r\n$7\r\nmessage\r\n$22\r\n__keyevent@0__:expired\r\n$7\r\nsession\r\n";
    let heard = roundtrip(&mut sub, b"", expect);
    tokio::time::timeout(std::time::Duration::from_secs(5), heard)
        .await
        .expect("the expired event arrives");
}

#[tokio::test]
async fn acl_changes_reach_open_connections() {
    let (mut admin, mut c) = pair().await;
    roundtrip(
        &mut admin,
        b"ACL SETUSER u on nopass ~* &a &b +get +set +multi +exec +subscribe\r\n",
        b"+OK\r\n",
    )
    .await;
    roundtrip(&mut c, b"AUTH u x\r\n", b"+OK\r\n").await;
    // Checked when queued and again when run.
    roundtrip(&mut c, b"MULTI\r\nSET k v\r\n", b"+OK\r\n+QUEUED\r\n").await;
    roundtrip(&mut admin, b"ACL SETUSER u -set\r\n", b"+OK\r\n").await;
    c.write_all(b"EXEC\r\n").await.unwrap();
    assert_eq!(line(&mut c).await, "*1\r\n");
    assert!(line(&mut c).await.starts_with("-NOPERM"));
    roundtrip(&mut c, b"GET k\r\n", b"$-1\r\n").await;

    // A subscriber who may no longer listen is closed; one who may, isn't.
    let subscribed = b"*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n";
    roundtrip(&mut c, b"SUBSCRIBE a\r\n", subscribed).await;
    roundtrip(
        &mut admin,
        b"ACL SETUSER u resetchannels &a\r\n",
        b"+OK\r\n",
    )
    .await;
    roundtrip(&mut admin, b"PUBLISH a hi\r\n", b":1\r\n").await;
    let message = b"*3\r\n$7\r\nmessage\r\n$1\r\na\r\n$2\r\nhi\r\n";
    roundtrip(&mut c, b"", message).await;
    roundtrip(
        &mut admin,
        b"ACL SETUSER u resetchannels &b\r\n",
        b"+OK\r\n",
    )
    .await;
    let mut rest = Vec::new();
    c.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}
