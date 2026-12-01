use std::io;
use std::io::ErrorKind;

use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_transport::CHANNEL_CAPACITY;
use codex_app_server_transport::ConnectionId;
use codex_app_server_transport::ConnectionOrigin;
use codex_app_server_transport::OutgoingMessage;
use codex_app_server_transport::QueuedOutgoingMessage;
use codex_app_server_transport::TransportEvent;
use codex_app_server_transport::next_connection_id;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Process-local registration capability for one host-enabled app-server.
/// This is an embedding API for trusted Rust code.
#[derive(Clone)]
pub struct ManagedLocalConnector {
    events: mpsc::Sender<TransportEvent>,
}

impl ManagedLocalConnector {
    pub(crate) fn new(events: mpsc::Sender<TransportEvent>) -> Self {
        Self { events }
    }

    /// Enqueues registration before the endpoint can send any messages. Its
    /// server-assigned ID is available before the embedder chooses to initialize.
    pub async fn connect(&self) -> io::Result<ManagedLocalConnection> {
        let connection_id = next_connection_id();
        let (input, mut requests) = mpsc::channel(CHANNEL_CAPACITY);
        let (writer, output) = mpsc::channel(CHANNEL_CAPACITY);
        let disconnect = CancellationToken::new();
        self.events
            .send(TransportEvent::ConnectionOpened {
                connection_id,
                origin: ConnectionOrigin::ManagedLocal,
                auth: None,
                writer,
                disconnect_sender: Some(disconnect.clone()),
            })
            .await
            .map_err(|_| io::Error::new(ErrorKind::BrokenPipe, "app-server processor is closed"))?;

        let events = self.events.clone();
        let closed = disconnect.clone();
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    biased;
                    _ = closed.cancelled() => break,
                    _ = events.closed() => break,
                    message = requests.recv() => {
                        let Some(message) = message else { break };
                        message
                    }
                };
                let sent = tokio::select! {
                    biased;
                    _ = closed.cancelled() => break,
                    sent = events.send(TransportEvent::IncomingMessage { connection_id, message }) => sent,
                };
                if sent.is_err() {
                    break;
                }
            }

            closed.cancel();
            drop(requests);
            let _ = events
                .send(TransportEvent::ConnectionClosed { connection_id })
                .await;
        });
        Ok(ManagedLocalConnection {
            connection_id,
            input,
            output,
            disconnect,
        })
    }
}

/// Bounded endpoint for an existing app-server session. The ID labels the
/// server-observed connection; authorization stays with the embedding host.
pub struct ManagedLocalConnection {
    connection_id: ConnectionId,
    input: mpsc::Sender<JSONRPCMessage>,
    output: mpsc::Receiver<QueuedOutgoingMessage>,
    disconnect: CancellationToken,
}

impl ManagedLocalConnection {
    pub fn connection_id(&self) -> ConnectionId {
        self.connection_id
    }

    /// Queues a message on this connection; callers cannot choose its sender ID.
    pub fn send(&self, message: JSONRPCMessage) -> io::Result<()> {
        if self.disconnect.is_cancelled() {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "app-server connection is closed",
            ));
        }
        self.input.try_send(message).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => {
                io::Error::new(ErrorKind::WouldBlock, "app-server connection queue is full")
            }
            mpsc::error::TrySendError::Closed(_) => {
                io::Error::new(ErrorKind::BrokenPipe, "app-server connection is closed")
            }
        })
    }

    /// Receives the next routed message, acknowledging delivery to the embedder.
    pub async fn receive(&mut self) -> Option<OutgoingMessage> {
        let queued = self.output.recv().await?;
        if let Some(complete) = queued.write_complete_tx {
            let _ = complete.send(());
        }
        Some(queued.message)
    }
}

impl Drop for ManagedLocalConnection {
    fn drop(&mut self) {
        self.disconnect.cancel();
    }
}

#[cfg(test)]
#[path = "managed_local_tests.rs"]
mod tests;
