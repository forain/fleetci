//! Commands survive a restart of the server.

use clap::Parser;
use fleet_cli::{Cli, Client, Settings};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Reads one request and returns its first line.
async fn request(c: &mut TcpStream) -> String {
    let mut buf = vec![0u8; 8192];
    let n = c.read(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf[..n])
        .lines()
        .next()
        .unwrap_or_default()
        .to_string()
}

async fn answer(c: &mut TcpStream, kind: &str, body: &str) {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    c.write_all(head.as_bytes()).await.unwrap();
    c.write_all(body.as_bytes()).await.unwrap();
    c.flush().await.unwrap();
}

async fn fleet(url: String, args: &[&str]) -> (i32, String) {
    let cli = Cli::try_parse_from([&["fleet"], args].concat()).unwrap();
    let client = Client::new(Settings { url, token: None }).unwrap();
    let mut out = Vec::new();
    let code = match fleet_cli::run(&cli, &client, &mut out).await {
        Ok(c) => c,
        Err(e) => panic!("{}", e.message),
    };
    (code, String::from_utf8(out).unwrap())
}

#[tokio::test]
async fn a_command_waits_for_the_server_to_come_back() {
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(700)).await;
        let l = TcpListener::bind(addr).await.unwrap();
        // Accepted, then gone before an answer: the old process going down.
        let (mut c, _) = l.accept().await.unwrap();
        request(&mut c).await;
        drop(c);
        let (mut c, _) = l.accept().await.unwrap();
        request(&mut c).await;
        answer(&mut c, "application/json", "[]").await;
    });
    let (code, out) = fleet(format!("http://{addr}"), &["machines", "--json"]).await;
    assert_eq!((code, out.trim()), (0, "[]"));
    server.await.unwrap();
}

#[tokio::test]
async fn a_long_poll_that_outlasts_the_retry_time_still_survives() {
    // Longer than the retry time before the server goes away.
    std::env::set_var("FLEET_RETRY_S", "2");
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut c, _) = l.accept().await.unwrap();
        request(&mut c).await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        drop(c);
        let (mut c, _) = l.accept().await.unwrap();
        request(&mut c).await;
        answer(&mut c, "application/json", "[]").await;
    });
    let (code, _) = fleet(format!("http://{addr}"), &["machines", "--json"]).await;
    assert_eq!(code, 0);
    server.await.unwrap();
}

#[tokio::test]
async fn a_followed_log_goes_on_where_it_broke_off() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let msg = |offset: u64, data: &str, end: bool| {
            let v = serde_json::json!({"offset": offset, "data": data, "end": end});
            format!("data: {v}\n\n")
        };
        let mut seen = Vec::new();
        let mut streams = 0;
        while streams < 2 {
            let (mut c, _) = l.accept().await.unwrap();
            let line = request(&mut c).await;
            if !line.contains("follow=1") {
                let logs = r#"[{"task":"j-1.t1","kind":"build","machine":"mac","bytes":6,"lines":2,"closed":false}]"#;
                answer(&mut c, "application/json", logs).await;
                continue;
            }
            streams += 1;
            seen.push(line);
            let body = if streams == 1 {
                msg(0, "one\n", false)
            } else {
                msg(4, "two\n", false) + &msg(8, "", true)
            };
            answer(&mut c, "text/event-stream", &body).await;
        }
        seen
    });
    let (code, out) = fleet(
        format!("http://{addr}"),
        &["logs", "j-1", "--task", "j-1.t1", "--follow"],
    )
    .await;
    assert_eq!((code, out.as_str()), (0, "one\ntwo\n"));
    let seen = server.await.unwrap();
    assert!(
        seen[0].contains("offset=0") && seen[1].contains("offset=4"),
        "{seen:?}"
    );
}
