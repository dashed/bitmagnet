//! The way to a server, which can be shut. To a crawler that is a database that has gone.

use std::net::{Ipv4Addr, SocketAddr};

use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

pub(crate) struct Door {
    pub(crate) address: SocketAddr,
    is_open: watch::Sender<bool>,
}

impl Door {
    pub(crate) async fn before(server: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await;
        let listener = listener.expect("listen for the crawler");
        let address = listener.local_addr().expect("the door's address");
        let (is_open, watched) = watch::channel(true);
        tokio::spawn(keep(listener, address, server, watched));
        Self { address, is_open }
    }

    /// Ends all connections, and refuses new ones.
    pub(crate) fn shut(&self) {
        self.is_open.send_replace(false);
    }

    pub(crate) fn open(&self) {
        self.is_open.send_replace(true);
    }
}

async fn keep(
    listener: TcpListener,
    address: SocketAddr,
    server: SocketAddr,
    mut is_open: watch::Receiver<bool>,
) {
    let mut listener = Some(listener);
    let mut passing = JoinSet::new();
    loop {
        if *is_open.borrow_and_update() {
            let hears = match listener.take() {
                Some(listener) => listener,
                None => TcpListener::bind(address).await.expect("listen again"),
            };
            tokio::select! {
                accepted = hears.accept() => {
                    let (mut client, _) = accepted.expect("a connection");
                    passing.spawn(async move {
                        if let Ok(mut server) = TcpStream::connect(server).await {
                            let _ = copy_bidirectional(&mut client, &mut server).await;
                        }
                    });
                }
                changed = is_open.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
            listener = Some(hears);
            while passing.try_join_next().is_some() {}
        } else {
            drop(listener.take());
            passing.shutdown().await;
            if is_open.changed().await.is_err() {
                return;
            }
        }
    }
}
