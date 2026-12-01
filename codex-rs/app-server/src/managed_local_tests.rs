use super::*;
use codex_app_server_protocol::JSONRPCNotification;
use pretty_assertions::assert_eq;
use tokio::time::Duration;
use tokio::time::timeout;

async fn event(events: &mut mpsc::Receiver<TransportEvent>) -> TransportEvent {
    timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("transport event")
        .expect("event stream is open")
}

fn initialized() -> JSONRPCMessage {
    JSONRPCMessage::Notification(JSONRPCNotification {
        method: "initialized".into(),
        params: None,
    })
}

#[tokio::test]
async fn allocator_tags_messages_and_closes_only_the_dropped_connection() {
    let (events, mut incoming) = mpsc::channel(CHANNEL_CAPACITY);
    let connector = ManagedLocalConnector::new(events);
    let first = connector.connect().await.expect("register first");
    let second = connector.connect().await.expect("register second");
    let first_id = first.connection_id();
    let second_id = second.connection_id();
    assert_ne!(first_id, second_id);

    for expected in [first_id, second_id] {
        let TransportEvent::ConnectionOpened {
            connection_id,
            origin,
            auth,
            ..
        } = event(&mut incoming).await
        else {
            panic!("expected connection registration");
        };
        assert_eq!(connection_id, expected);
        assert_eq!(origin, ConnectionOrigin::ManagedLocal);
        assert!(auth.is_none());
    }

    first.send(initialized()).expect("queue first message");
    assert!(matches!(
        event(&mut incoming).await,
        TransportEvent::IncomingMessage { connection_id, .. } if connection_id == first_id
    ));
    drop(first);
    assert!(matches!(
        event(&mut incoming).await,
        TransportEvent::ConnectionClosed { connection_id } if connection_id == first_id
    ));

    second.send(initialized()).expect("queue second message");
    assert!(matches!(
        event(&mut incoming).await,
        TransportEvent::IncomingMessage { connection_id, .. } if connection_id == second_id
    ));
    drop(second);
    assert!(matches!(
        event(&mut incoming).await,
        TransportEvent::ConnectionClosed { connection_id } if connection_id == second_id
    ));
    drop(connector);
    assert!(
        timeout(Duration::from_secs(2), incoming.recv())
            .await
            .expect("all transport producers stopped")
            .is_none()
    );
}
