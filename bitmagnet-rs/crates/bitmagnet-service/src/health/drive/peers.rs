//! Other servers, which say how they are when the driver lets them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result};
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// The question that a server has and that nobody has answered yet.
type Waiting = Arc<Mutex<Option<oneshot::Sender<String>>>>;

pub(super) struct Peers(BTreeMap<String, Peer>);

struct Peer {
    url: String,
    waiting: Waiting,
}

impl Peers {
    pub(super) async fn start(names: &[String]) -> Result<Self> {
        let mut peers = BTreeMap::new();
        for name in names {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let peer = Peer {
                url: format!("http://{}/graphql", listener.local_addr()?),
                waiting: Waiting::default(),
            };
            let waiting = Arc::clone(&peer.waiting);
            tokio::spawn(async move {
                while let Ok((client, _)) = listener.accept().await {
                    // An error closes the connection, and that is all that the client sees of it.
                    tokio::spawn(serve(client, Arc::clone(&waiting)));
                }
            });
            peers.insert(name.clone(), peer);
        }
        Ok(Self(peers))
    }

    pub(super) fn urls(&self) -> Vec<String> {
        self.0.values().map(|peer| peer.url.clone()).collect()
    }

    pub(super) fn url(&self, name: &str) -> &str {
        &self.0[name].url
    }

    pub(super) fn is_asked(&self, name: &str) -> bool {
        self.0[name].waiting.lock().expect("no panic").is_some()
    }

    pub(super) fn says_that_it_is_up(&self, name: &str) -> Result<()> {
        let check = json!({
            "key": name,
            "status": "up",
            "timestamp": "2026-01-02T03:04:05.678901Z",
            "error": null,
        });
        let answer = json!({ "data": {
            "health": { "status": "up", "checks": [check] },
            "workers": { "listAll": { "workers": [
                { "key": format!("worker_{name}"), "started": true },
            ] } },
        } });
        self.reply(name, http("200 OK", &answer.to_string()))
    }

    /// There is more than one way to give no answer. `way` picks one.
    pub(super) fn is_broken(&self, name: &str, way: u32) -> Result<()> {
        let reply = match way % 5 {
            0 => http("500 Internal Server Error", "{}"),
            1 => http("200 OK", r#"{"errors":[{"message":"broken"}],"data":null}"#),
            2 => http("200 OK", "<html>"),
            3 => http("200 OK", "{}"),
            // Nothing at all, and the connection ends.
            _ => String::new(),
        };
        self.reply(name, reply)
    }

    fn reply(&self, name: &str, reply: String) -> Result<()> {
        let waiting = self.0[name].waiting.lock().expect("no panic").take();
        let waiting = waiting.with_context(|| format!("nobody has asked {name}"))?;
        // The client can have left meanwhile.
        let _ = waiting.send(reply);
        Ok(())
    }
}

async fn serve(mut client: TcpStream, waiting: Waiting) -> std::io::Result<()> {
    let mut asked = Vec::new();
    while !is_whole(&asked) {
        if client.read_buf(&mut asked).await? == 0 {
            return Ok(());
        }
    }
    let (reply, told) = oneshot::channel();
    *waiting.lock().expect("no panic") = Some(reply);
    let mut more = [0];
    tokio::select! {
        reply = told => {
            client.write_all(reply.unwrap_or_default().as_bytes()).await?;
            client.shutdown().await
        }
        // The client has left.
        _ = client.read(&mut more) => {
            waiting.lock().expect("no panic").take();
            Ok(())
        }
    }
}

fn http(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Whether the head and the whole body are there.
fn is_whole(request: &[u8]) -> bool {
    let request = String::from_utf8_lossy(request);
    let Some((head, body)) = request.split_once("\r\n\r\n") else {
        return false;
    };
    let mut lengths = head.lines().filter_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().ok())?
    });
    body.len() >= lengths.next_back().unwrap_or_default()
}
