//! Runtime-owned sidecar notification relay.
//!
//! The sidecar exposes exactly one notification stream and exactly one reader.
//! Sessions come and go (sign-out, sign-in, mode switch), so the stream must
//! outlive any one session. This relay owns the receiver for the whole engine
//! process and hands each auth or engine phase a *lease*: a fresh bounded
//! channel fed from the real stream.
//!
//! A lease can be dropped at any phase boundary without touching the real
//! stream. Notifications that arrive while no lease is active (for example
//! between a `SignOut` teardown and the next sign-in) are buffered and replayed
//! into the next lease, so login URLs and Drive events are not lost and the
//! sidecar reader is never closed or replaced.

use std::collections::VecDeque;

use tokio::{sync::mpsc, task::JoinHandle};

use crate::sidecar::{Notification, NotificationStream};

/// Capacity of one auth/session lease.
const LEASE_CAPACITY: usize = 64;
/// Capacity of the runtime -> relay lease requests.
const REQUEST_CAPACITY: usize = 4;
/// Upper bound on notifications buffered while no lease is active. At the cap
/// the relay stops draining the real stream, which applies normal sidecar
/// backpressure instead of growing without bound.
const MAX_BACKLOG: usize = 1024;

/// Process-owned notification source with per-phase leases.
pub(crate) struct NotificationRelay {
    requests: mpsc::Sender<mpsc::Sender<Notification>>,
    task: JoinHandle<()>,
}

impl NotificationRelay {
    /// Takes ownership of the process's only notification stream.
    pub(crate) fn start(stream: NotificationStream) -> Self {
        let (requests, request_rx) = mpsc::channel(REQUEST_CAPACITY);
        let task = tokio::spawn(relay_loop(stream, request_rx));
        Self { requests, task }
    }

    /// Opens a lease for one auth gate or engine session.
    ///
    /// A relay that already stopped (sidecar EOF) returns a channel that is
    /// immediately closed, so the caller observes the same EOF instead of a
    /// silently created replacement stream.
    pub(crate) async fn lease(&self) -> NotificationStream {
        let (lease_tx, lease_rx) = mpsc::channel(LEASE_CAPACITY);
        if self.requests.send(lease_tx).await.is_err() {
            let (_closed_tx, closed_rx) = mpsc::channel(1);
            return closed_rx;
        }
        lease_rx
    }

    /// Stops the relay and drops the real stream. Called once after the
    /// runtime loop, before the sidecar child is reaped.
    pub(crate) async fn shutdown(self) {
        let Self { requests, task } = self;
        drop(requests);
        task.abort();
        let _ = task.await;
    }
}

async fn relay_loop(
    mut stream: NotificationStream,
    mut requests: mpsc::Receiver<mpsc::Sender<Notification>>,
) {
    let mut current: Option<mpsc::Sender<Notification>> = None;
    let mut backlog: VecDeque<Notification> = VecDeque::new();

    loop {
        if let Some(notification) = backlog.pop_front() {
            let Some(sender) = current.clone() else {
                backlog.push_front(notification);
                if backlog.len() >= MAX_BACKLOG {
                    match requests.recv().await {
                        Some(sender) => current = Some(sender),
                        None => return,
                    }
                    continue;
                }
                tokio::select! {
                    request = requests.recv() => match request {
                        Some(sender) => current = Some(sender),
                        None => return,
                    },
                    incoming = stream.recv() => match incoming {
                        Some(notification) => backlog.push_back(notification),
                        None => return,
                    },
                }
                continue;
            };

            tokio::select! {
                biased;
                request = requests.recv() => match request {
                    Some(sender) => {
                        backlog.push_front(notification);
                        current = Some(sender);
                    }
                    None => return,
                },
                permit = sender.reserve() => match permit {
                    Ok(permit) => permit.send(notification),
                    Err(_) => {
                        // The lease receiver is gone; keep the event for the
                        // next lease instead of dropping it.
                        current = None;
                        backlog.push_front(notification);
                    }
                },
            }
            continue;
        }

        if let Some(sender) = current.clone() {
            tokio::select! {
                biased;
                request = requests.recv() => match request {
                    Some(sender) => current = Some(sender),
                    None => return,
                },
                incoming = stream.recv() => match incoming {
                    Some(notification) => {
                        tokio::select! {
                            biased;
                            request = requests.recv() => match request {
                                Some(sender) => {
                                    backlog.push_front(notification);
                                    current = Some(sender);
                                }
                                None => return,
                            },
                            permit = sender.reserve() => match permit {
                                Ok(permit) => permit.send(notification),
                                Err(_) => {
                                    current = None;
                                    backlog.push_front(notification);
                                }
                            },
                        }
                    }
                    None => return,
                },
            }
        } else if backlog.len() >= MAX_BACKLOG {
            match requests.recv().await {
                Some(sender) => current = Some(sender),
                None => return,
            }
        } else {
            tokio::select! {
                request = requests.recv() => match request {
                    Some(sender) => current = Some(sender),
                    None => return,
                },
                incoming = stream.recv() => match incoming {
                    Some(notification) => backlog.push_back(notification),
                    None => return,
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn url(code: &str) -> Notification {
        Notification::AuthSignInUrl {
            url: "https://account.example/login".to_owned(),
            user_code: code.to_owned(),
        }
    }

    async fn next(receiver: &mut NotificationStream) -> Notification {
        tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("relay delivery timed out")
            .expect("relay stream closed")
    }

    #[tokio::test]
    async fn notification_survives_a_dropped_lease() {
        let (stream_tx, stream_rx) = mpsc::channel(8);
        let relay = NotificationRelay::start(stream_rx);

        let first_lease = relay.lease().await;
        drop(first_lease);
        stream_tx.send(url("AFTER-DROP")).await.unwrap();

        let mut next_lease = relay.lease().await;
        assert_eq!(next(&mut next_lease).await, url("AFTER-DROP"));
        relay.shutdown().await;
    }

    #[tokio::test]
    async fn notifications_are_replayed_in_order_to_the_next_lease() {
        let (stream_tx, stream_rx) = mpsc::channel(8);
        let relay = NotificationRelay::start(stream_rx);

        stream_tx.send(url("FIRST")).await.unwrap();
        stream_tx.send(url("SECOND")).await.unwrap();

        let mut lease = relay.lease().await;
        assert_eq!(next(&mut lease).await, url("FIRST"));
        assert_eq!(next(&mut lease).await, url("SECOND"));
        relay.shutdown().await;
    }
}
