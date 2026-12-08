//! Integration tests against an in-process mock IRC server.
//!
//! No real network: each test spins up a `TcpListener` on `127.0.0.1:0`, hands
//! the assigned port to the client, and scripts both sides of the conversation.

use std::time::Duration;

use sic_irc::{IrcClient, IrcClientOptions, IrcEvent};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Listen on a random port on loopback and return (port, listener).
async fn bind_local() -> (u16, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (port, listener)
}

/// Pull events until one matches the predicate, with a timeout. Returns the
/// matched event so the caller can assert on its contents. Panics on timeout
/// so a hung test fails fast instead of running out the test framework's
/// 60-second outer timeout.
async fn wait_for(
    rx: &mut mpsc::Receiver<IrcEvent>,
    pred: impl Fn(&IrcEvent) -> bool,
    label: &str,
) -> IrcEvent {
    // CI runners are slow when shoveling MiBs across loopback under a
    // current-thread runtime. 30 s is plenty for any non-buggy test path.
    let deadline = Duration::from_secs(30);
    timeout(deadline, async {
        loop {
            let ev = rx.recv().await.expect("event channel closed");
            if pred(&ev) {
                return ev;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timeout waiting for {label}"))
}

/// Read one CRLF-terminated line from the server-side socket.
async fn read_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> String {
    let mut buf = String::new();
    reader.read_line(&mut buf).await.unwrap();
    while buf.ends_with('\n') || buf.ends_with('\r') {
        buf.pop();
    }
    buf
}

#[tokio::test]
async fn raw_mode_connects_and_emits_socket_connected() {
    let (port, listener) = bind_local().await;

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        // Hold the connection open briefly so the client side can observe it.
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(sock);
    });

    let opts = IrcClientOptions::new("127.0.0.1", port);
    let (_client, mut events) = IrcClient::connect(opts);

    let ev = wait_for(
        &mut events,
        |e| matches!(e, IrcEvent::SocketConnected),
        "SocketConnected",
    )
    .await;
    assert!(matches!(ev, IrcEvent::SocketConnected));

    server.await.unwrap();
}

#[tokio::test]
async fn pipe_surfaces_inbound_lines_and_never_auto_replies() {
    // The transport speaks no IRC protocol: even a server PING is just surfaced
    // as an inbound Raw line — the caller owns PING/PONG and all registration.
    let (port, listener) = bind_local().await;

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let (rd, mut wr) = sock.into_split();
        let mut reader = BufReader::new(rd);

        wr.write_all(b"PING :payload-42\r\n").await.unwrap();

        // Nothing must come back on its own (no auto-PONG, no registration).
        let mut buf = String::new();
        let idle = timeout(Duration::from_secs(1), reader.read_line(&mut buf)).await;
        assert!(
            idle.is_err(),
            "pure pipe must not write anything unprompted (got {buf:?})"
        );
    });

    let opts = IrcClientOptions::new("127.0.0.1", port);
    let (_client, mut events) = IrcClient::connect(opts);

    wait_for(
        &mut events,
        |e| matches!(e, IrcEvent::Raw { line } if line == "PING :payload-42"),
        "inbound PING raw",
    )
    .await;

    server.await.unwrap();
}

#[tokio::test]
async fn closed_event_emitted_on_server_disconnect() {
    let (port, listener) = bind_local().await;

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        // Immediate close.
        drop(sock);
    });

    let opts = IrcClientOptions::new("127.0.0.1", port);
    let (_client, mut events) = IrcClient::connect(opts);

    wait_for(&mut events, |e| matches!(e, IrcEvent::Closed), "Closed").await;

    server.await.unwrap();
}

#[tokio::test]
async fn buffer_overflow_drops_connection() {
    use sic_irc::IrcError;
    let (port, listener) = bind_local().await;

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let (_rd, mut wr) = sock.into_split();
        // Send > 2 MiB of data with no CRLF.
        let chunk = vec![b'X'; 65_536];
        for _ in 0..40 {
            if wr.write_all(&chunk).await.is_err() {
                return;
            }
        }
    });

    let opts = IrcClientOptions::new("127.0.0.1", port);
    let (_client, mut events) = IrcClient::connect(opts);

    let expected = IrcError::BufferOverflow.to_string();
    wait_for(
        &mut events,
        |e| matches!(e, IrcEvent::Error(msg) if msg == &expected),
        "BufferOverflow error",
    )
    .await;

    server.await.unwrap();
}

/// Reads lines until the client has been idle for `idle`, returning them in arrival order.
async fn read_until_idle<R: AsyncBufRead + Unpin>(reader: &mut R, idle: Duration) -> Vec<String> {
    let mut lines = Vec::new();
    loop {
        let mut buf = String::new();
        match timeout(idle, reader.read_line(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return lines,
            Ok(Ok(_)) => lines.push(buf.trim_end_matches(['\r', '\n']).to_owned()),
        }
    }
}

async fn connect_raw(port: u16) -> IrcClient {
    let (client, mut events) = IrcClient::connect(IrcClientOptions::new("127.0.0.1", port));
    wait_for(
        &mut events,
        |e| matches!(e, IrcEvent::SocketConnected),
        "SocketConnected",
    )
    .await;
    client
}

#[tokio::test]
async fn lines_over_the_burst_are_delayed_in_order_not_dropped() {
    let (port, listener) = bind_local().await;
    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(sock);
        read_until_idle(&mut reader, Duration::from_secs(2)).await
    });

    let client = connect_raw(port).await;
    let sent: Vec<String> = (0..60).map(|i| format!("PRIVMSG #c :{i}")).collect();
    for line in &sent {
        client.send(line.clone()).await.unwrap();
    }

    assert_eq!(server.await.unwrap(), sent);
}

#[tokio::test]
async fn send_writes_line_with_crlf_and_strips_injection() {
    let (port, listener) = bind_local().await;

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let (rd, _wr) = sock.into_split();
        let mut reader = BufReader::new(rd);
        // Injected CR/LF must collapse onto a single wire line. A single
        // read returning the whole concatenated payload IS the proof: if
        // the second segment had been sent as its own line, this read
        // would have stopped at the first \n.
        let line = read_line(&mut reader).await;
        assert_eq!(line, "PRIVMSG #c :helloINJECTED OPERevilworld");
    });

    let opts = IrcClientOptions::new("127.0.0.1", port);
    let (client, mut events) = IrcClient::connect(opts);

    wait_for(
        &mut events,
        |e| matches!(e, IrcEvent::SocketConnected),
        "SocketConnected",
    )
    .await;
    client
        .send("PRIVMSG #c :hello\r\nINJECTED OPER\nevilworld")
        .await
        .unwrap();

    server.await.unwrap();
}
