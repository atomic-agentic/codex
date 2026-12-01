//! An embedding host's decisions reach the threads the server starts, and
//! without a host the server decides as it always has.

use super::ConnectionSessionState;
use super::MessageProcessor;
use super::message_processor_tracing_tests::build_test_processor;
use super::message_processor_tracing_tests::build_test_processor_with_host;
use crate::AppServerHost;
use crate::AppServerHostHandle;
use crate::AppServerRuntimeOptions;
use crate::HostRecordedFork;
use crate::HostRecordedForkError;
use crate::HostRecordedForkGrant;
use crate::ManagedLocalOperationGrant;
use crate::ManagedLocalRequest;
use crate::outgoing_message::ConnectionId;
use crate::outgoing_message::OutgoingEnvelope;
use crate::outgoing_message::OutgoingMessage;
use crate::transport::AppServerTransport;
use crate::transport::ConnectionOrigin;
use anyhow::Result;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_core::StartThreadOptions;
use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_login::AuthManager;
use codex_protocol::ThreadId;
use codex_protocol::protocol::Event;
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::mpsc;

/// A host that builds every thread's configuration itself, with its own
/// working directory, refuses a request named `refuse`, and records what it
/// was asked and what it saw.
struct RecordingHost {
    home: PathBuf,
    cwd: PathBuf,
    asked: Mutex<Vec<ThreadStartParams>>,
    seen: Mutex<Vec<ThreadId>>,
    started: Mutex<Vec<ThreadId>>,
}

impl AppServerHost for RecordingHost {
    fn thread_config<'a>(
        &'a self,
        params: &'a ThreadStartParams,
    ) -> BoxFuture<'a, Option<Result<Config, String>>> {
        Box::pin(async move {
            self.asked
                .lock()
                .expect("host record lock")
                .push(params.clone());
            if params.service_name.as_deref() == Some("refuse") {
                return Some(Err("the host refuses this thread".to_string()));
            }
            let config = ConfigBuilder::default()
                .codex_home(self.home.clone())
                .fallback_cwd(Some(self.cwd.clone()))
                .build()
                .await
                .map_err(|err| err.to_string());
            Some(config.map(|mut config| {
                config.ephemeral = true;
                config
            }))
        })
    }

    fn on_thread_event(&self, thread_id: ThreadId, _event: &Event) {
        self.seen.lock().expect("host record lock").push(thread_id);
    }

    fn on_thread_started(&self, thread_id: ThreadId, _thread: &Arc<codex_core::CodexThread>) {
        self.started
            .lock()
            .expect("host record lock")
            .push(thread_id);
    }
}

async fn processor(
    home: &TempDir,
    host: Option<AppServerHostHandle>,
) -> Result<(
    Arc<MessageProcessor>,
    mpsc::Receiver<OutgoingEnvelope>,
    Arc<ConnectionSessionState>,
)> {
    let config = Arc::new(
        ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .build()
            .await?,
    );
    let auth =
        AuthManager::shared_from_config(config.as_ref(), /*enable_codex_api_key_env*/ false)
            .await?;
    let (processor, outgoing) = match host {
        Some(host) => build_test_processor_with_host(config, auth, Some(host)).await,
        None => build_test_processor(config, auth).await,
    };
    let session = Arc::new(ConnectionSessionState::new(ConnectionOrigin::WebSocket));
    send(
        &processor,
        &session,
        json!({"id": 1, "method": "initialize", "params": {
            "clientInfo": {"name": "host-test", "version": "1"},
            "capabilities": {"experimentalApi": true}
        }}),
    )
    .await;
    Ok((processor, outgoing, session))
}

const CONNECTION: ConnectionId = ConnectionId(1);

/// Runs `future` on a runtime whose threads have the stack a thread start
/// needs, as the crate's other thread tests do.
fn with_stack<F>(future: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send + 'static,
{
    const STACK: usize = 16 * 1024 * 1024;
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK)
                .enable_all()
                .build()?
                .block_on(future)
        })?
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

async fn send(
    processor: &Arc<MessageProcessor>,
    session: &Arc<ConnectionSessionState>,
    request: serde_json::Value,
) {
    send_as(processor, CONNECTION, session, request).await;
}

async fn send_as(
    processor: &Arc<MessageProcessor>,
    connection_id: ConnectionId,
    session: &Arc<ConnectionSessionState>,
    request: serde_json::Value,
) {
    let transport = match session.origin {
        ConnectionOrigin::ManagedLocal => AppServerTransport::Off,
        _ => AppServerTransport::WebSocket {
            bind_address: "127.0.0.1:0".parse().expect("loopback address"),
        },
    };
    processor
        .process_request(
            connection_id,
            serde_json::from_value(request).expect("JSON-RPC request"),
            &transport,
            Arc::clone(session),
        )
        .await;
}

/// The result or error the server sent for request `id`.
async fn reply(
    outgoing: &mut mpsc::Receiver<OutgoingEnvelope>,
    id: i64,
) -> Result<serde_json::Value, String> {
    loop {
        let envelope = tokio::time::timeout(Duration::from_secs(30), outgoing.recv())
            .await
            .expect("timed out waiting for a reply")
            .expect("outgoing channel closed");
        let OutgoingEnvelope::ToConnection { message, .. } = envelope else {
            continue;
        };
        match message {
            OutgoingMessage::Response(response) if response.id == RequestId::Integer(id) => {
                return Ok(serde_json::to_value(response.result).expect("result serializes"));
            }
            OutgoingMessage::Error(error) if error.id == RequestId::Integer(id) => {
                return Err(error.error.message);
            }
            _ => {}
        }
    }
}

#[test]
fn runtime_options_have_no_host_by_default() {
    assert_eq!(AppServerRuntimeOptions::default().host, None);
}

#[test]
fn managed_recorded_fork_requires_a_grant_and_drops_unhandled_grants() -> Result<()> {
    with_stack(async {
        let home = TempDir::new()?;
        let cwd = TempDir::new()?;
        let host = Arc::new(RecordingHost {
            home: home.path().to_path_buf(),
            cwd: cwd.path().to_path_buf(),
            asked: Mutex::new(Vec::new()),
            seen: Mutex::new(Vec::new()),
            started: Mutex::new(Vec::new()),
        });
        let (processor, _outgoing, _) =
            processor(&home, Some(AppServerHostHandle::new(host.clone()))).await?;
        let mut config = ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .fallback_cwd(Some(cwd.path().to_path_buf()))
            .build()
            .await?;
        config.ephemeral = false;
        let source = ThreadId::new();
        let (sender, mut incoming) = mpsc::channel(1);
        let fork = HostRecordedFork(sender);
        let (refused, ()) = tokio::join!(
            fork.fork_through_completed_turn(
                source,
                "nonexistent-checkpoint".to_string(),
                StartThreadOptions::new(config.clone()),
            ),
            async {
                let request = incoming.recv().await.expect("host fork request");
                processor
                    .host_recorded_fork(request, /*managed_local*/ true)
                    .await;
            },
        );
        assert!(matches!(
            refused,
            Err(HostRecordedForkError::AuthorityRefused(_))
        ));

        // An authorization closure is never invoked when Codex cannot
        // prepare the named source, or when the request cannot be enqueued.
        let capture = Arc::new(());
        let grant = || -> HostRecordedForkGrant {
            let capture = Arc::clone(&capture);
            Box::new(move |_| {
                drop(capture);
                panic!("grant must not run without a prepared source and checkpoint")
            })
        };
        let (unprepared, ()) = tokio::join!(
            fork.fork_through_completed_turn_authorized(
                source,
                "nonexistent-checkpoint".to_string(),
                StartThreadOptions::new(config.clone()),
                grant(),
            ),
            async {
                let request = incoming.recv().await.expect("host fork request");
                processor
                    .host_recorded_fork(request, /*managed_local*/ true)
                    .await;
            },
        );
        assert!(matches!(unprepared, Err(HostRecordedForkError::Store(_))));
        assert_eq!(Arc::strong_count(&capture), 1);
        drop(incoming);
        let unavailable = fork
            .fork_through_completed_turn_authorized(
                source,
                "nonexistent-checkpoint".to_string(),
                StartThreadOptions::new(config),
                grant(),
            )
            .await;
        assert!(matches!(
            unavailable,
            Err(HostRecordedForkError::Unavailable)
        ));
        assert_eq!(Arc::strong_count(&capture), 1);
        assert!(
            host.started
                .lock()
                .expect("host started threads")
                .is_empty()
        );
        Ok(())
    })
}

struct ManagedMutationHost {
    current_connection: AtomicU64,
    seen: Mutex<Vec<(u64, RequestId, &'static str)>>,
}

impl AppServerHost for ManagedMutationHost {
    fn authorize_managed_local_request<'a>(
        &'a self,
        call: ManagedLocalRequest<'a>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.seen.lock().expect("managed requests").push((
                call.connection_id,
                call.request.id().clone(),
                call.request.method_name(),
            ));
            if call.connection_id == self.current_connection.load(Ordering::Acquire)
                && matches!(
                    call.request,
                    ClientRequest::ThreadStart {
                        request_id: RequestId::Integer(20),
                        params,
                    } if params.service_name.as_deref() == Some("managed-grant")
                )
            {
                return Ok(());
            }
            Err("no authority for this connection and request".into())
        })
    }
}

#[test]
fn managed_local_mutations_use_the_handling_time_connection_and_request() -> Result<()> {
    with_stack(async {
        let home = TempDir::new()?;
        let host = Arc::new(ManagedMutationHost {
            current_connection: AtomicU64::new(2),
            seen: Mutex::new(Vec::new()),
        });
        let handle = AppServerHostHandle::new(host.clone());
        let (processor, mut outgoing, ordinary) = processor(&home, Some(handle)).await?;
        let _ = reply(&mut outgoing, 1)
            .await
            .expect("ordinary peer initializes");
        let old = Arc::new(ConnectionSessionState::new(ConnectionOrigin::ManagedLocal));
        let new = Arc::new(ConnectionSessionState::new(ConnectionOrigin::ManagedLocal));
        for (connection_id, request_id, session) in [(2, 11, &old), (3, 12, &new)] {
            send_as(
                &processor,
                ConnectionId(connection_id),
                session,
                json!({"id": request_id, "method": "initialize", "params": {
                    "clientInfo": {"name": "managed-host-test", "version": "1"}
                }}),
            )
            .await;
            let _ = reply(&mut outgoing, request_id)
                .await
                .expect("managed peer initializes");
        }
        let start = |id, service| {
            json!({
                "id": id, "method": "thread/start",
                "params": {"ephemeral": true, "serviceName": service}
            })
        };
        send_as(
            &processor,
            ConnectionId(2),
            &old,
            start(20, "managed-grant"),
        )
        .await;
        let first: ThreadStartResponse = serde_json::from_value(
            reply(&mut outgoing, 20)
                .await
                .expect("the current grant is accepted"),
        )?;
        host.current_connection.store(3, Ordering::Release);
        for (connection_id, session, request) in [
            (2, &old, start(20, "managed-grant")),
            (3, &new, start(20, "different-input")),
        ] {
            send_as(&processor, ConnectionId(connection_id), session, request).await;
            assert_eq!(
                reply(&mut outgoing, 20).await.expect_err("wrong authority"),
                "no authority for this connection and request"
            );
        }
        send_as(
            &processor,
            ConnectionId(3),
            &new,
            json!({"id": 21, "method": "thread/archive", "params": {"threadId": first.thread.id}}),
        )
        .await;
        assert_eq!(
            reply(&mut outgoing, 21)
                .await
                .expect_err("unregistered mutation"),
            "request is unavailable on managed local transport"
        );
        send_as(
            &processor,
            ConnectionId(3),
            &new,
            start(20, "managed-grant"),
        )
        .await;
        let _ = reply(&mut outgoing, 20)
            .await
            .expect("the replacement grant is accepted");
        send(&processor, &ordinary, start(22, "ordinary-peer")).await;
        let _ = reply(&mut outgoing, 22)
            .await
            .expect("ordinary dispatch is independent");
        assert_eq!(
            *host.seen.lock().expect("managed requests"),
            vec![
                (2, RequestId::Integer(20), "thread/start"),
                (2, RequestId::Integer(20), "thread/start"),
                (3, RequestId::Integer(20), "thread/start"),
                (3, RequestId::Integer(20), "thread/start"),
            ]
        );
        Ok(())
    })
}

#[derive(Default)]
struct ManagedTurnHost {
    prepared: AtomicU64,
    checked: Arc<AtomicU64>,
}

impl AppServerHost for ManagedTurnHost {
    fn prepare_managed_local_turn_start<'a>(
        &'a self,
        call: ManagedLocalRequest<'a>,
    ) -> BoxFuture<'a, Result<ManagedLocalOperationGrant, String>> {
        Box::pin(async move {
            let ClientRequest::TurnStart { request_id, params } = call.request else {
                panic!("expected a typed turn/start");
            };
            assert_eq!(call.connection_id, 2);
            assert!(matches!(request_id, RequestId::Integer(31 | 32)));
            assert_eq!(
                params.client_user_message_id.as_deref(),
                Some("fixture-input")
            );
            self.prepared.fetch_add(1, Ordering::Relaxed);
            let checked = Arc::clone(&self.checked);
            let grant: ManagedLocalOperationGrant = Box::new(move || {
                Box::pin(async move {
                    checked.fetch_add(1, Ordering::Relaxed);
                    Err("managed turn grant denied at submission".into())
                })
            });
            Ok(grant)
        })
    }
}

#[test]
fn managed_turn_grant_is_consumed_only_after_turn_preparation() -> Result<()> {
    with_stack(async {
        let home = TempDir::new()?;
        let host = Arc::new(ManagedTurnHost::default());
        let (processor, mut outgoing, ordinary) =
            processor(&home, Some(AppServerHostHandle::new(host.clone()))).await?;
        let _ = reply(&mut outgoing, 1)
            .await
            .expect("ordinary peer initializes");
        send(
            &processor,
            &ordinary,
            json!({"id": 2, "method": "thread/start", "params": {"ephemeral": true}}),
        )
        .await;
        let started: ThreadStartResponse = serde_json::from_value(
            reply(&mut outgoing, 2)
                .await
                .expect("ordinary peer starts a thread"),
        )?;
        let managed = Arc::new(ConnectionSessionState::new(ConnectionOrigin::ManagedLocal));
        send_as(
            &processor,
            ConnectionId(2),
            &managed,
            json!({"id": 30, "method": "initialize", "params": {
                "clientInfo": {"name": "managed-turn-test", "version": "1"},
                "capabilities": {"experimentalApi": true}
            }}),
        )
        .await;
        let _ = reply(&mut outgoing, 30)
            .await
            .expect("managed peer initializes");
        let start = |id| {
            json!({"id": id, "method": "turn/start", "params": {
                "threadId": started.thread.id,
                "clientUserMessageId": "fixture-input",
                "input": [{"type": "text", "text": "a valid input"}],
            }})
        };
        let mut invalid = start(31);
        invalid["params"]["toolOutput"] = json!({"name": "tool", "output": "bad combination"});
        send_as(&processor, ConnectionId(2), &managed, invalid).await;
        assert_eq!(
            reply(&mut outgoing, 31)
                .await
                .expect_err("invalid turn input"),
            "`toolOutput` cannot be combined with nonempty `input`"
        );
        assert_eq!(host.prepared.load(Ordering::Relaxed), 1);
        assert_eq!(host.checked.load(Ordering::Relaxed), 0);

        send_as(&processor, ConnectionId(2), &managed, start(32)).await;
        assert_eq!(
            reply(&mut outgoing, 32)
                .await
                .expect_err("late grant refuses"),
            "managed turn grant denied at submission"
        );
        assert_eq!(host.prepared.load(Ordering::Relaxed), 2);
        assert_eq!(host.checked.load(Ordering::Relaxed), 1);
        Ok(())
    })
}

#[test]
fn without_a_host_thread_start_uses_the_requested_cwd() -> Result<()> {
    with_stack(without_a_host_thread_start_uses_the_requested_cwd_inner())
}

async fn without_a_host_thread_start_uses_the_requested_cwd_inner() -> Result<()> {
    let home = TempDir::new()?;
    let requested = TempDir::new()?;
    let (processor, mut outgoing, session) = processor(&home, None).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": {
            "ephemeral": true,
            "cwd": requested.path(),
        }}),
    )
    .await;
    let started: ThreadStartResponse = serde_json::from_value(
        reply(&mut outgoing, 2)
            .await
            .expect("thread/start succeeds"),
    )?;
    assert_eq!(
        started.cwd.as_path(),
        requested.path().canonicalize()?.as_path()
    );
    Ok(())
}

#[test]
fn a_host_builds_the_thread_config_and_sees_its_events() -> Result<()> {
    with_stack(a_host_builds_the_thread_config_and_sees_its_events_inner())
}

async fn a_host_builds_the_thread_config_and_sees_its_events_inner() -> Result<()> {
    let home = TempDir::new()?;
    let hosts_cwd = TempDir::new()?;
    let requested = TempDir::new()?;
    let host = Arc::new(RecordingHost {
        home: home.path().to_path_buf(),
        cwd: hosts_cwd.path().canonicalize()?,
        asked: Mutex::new(Vec::new()),
        seen: Mutex::new(Vec::new()),
        started: Mutex::new(Vec::new()),
    });
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": {
            "ephemeral": true,
            "cwd": requested.path(),
            "serviceName": "atom",
        }}),
    )
    .await;
    let started: ThreadStartResponse = serde_json::from_value(
        reply(&mut outgoing, 2)
            .await
            .expect("thread/start succeeds"),
    )?;
    // The host's working directory, not the request's.
    assert_eq!(
        started.cwd.as_path(),
        hosts_cwd.path().canonicalize()?.as_path()
    );
    let asked = host.asked.lock().expect("host record lock").clone();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].service_name.as_deref(), Some("atom"));
    // The host is handed the thread before the request is answered.
    let thread_id = ThreadId::from_string(&started.thread.id)?;
    assert_eq!(
        host.started.lock().expect("host record lock").clone(),
        vec![thread_id]
    );
    // The host sees the thread's events in-process.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !host
        .seen
        .lock()
        .expect("host record lock")
        .contains(&thread_id)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the host saw no event of thread {thread_id}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[test]
fn a_host_refusal_refuses_thread_start() -> Result<()> {
    with_stack(a_host_refusal_refuses_thread_start_inner())
}

async fn a_host_refusal_refuses_thread_start_inner() -> Result<()> {
    let home = TempDir::new()?;
    let host = Arc::new(RecordingHost {
        home: home.path().to_path_buf(),
        cwd: home.path().canonicalize()?,
        asked: Mutex::new(Vec::new()),
        seen: Mutex::new(Vec::new()),
        started: Mutex::new(Vec::new()),
    });
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": {
            "ephemeral": true,
            "serviceName": "refuse",
        }}),
    )
    .await;
    assert_eq!(
        reply(&mut outgoing, 2).await,
        Err("the host refuses this thread".to_string())
    );
    Ok(())
}

/// A host that builds every thread's configuration as [`RecordingHost`]
/// does, refuses every request that moves a thread's environments and
/// every fork or reload, and keeps each thread it is handed.
struct RefusingHost {
    home: PathBuf,
    cwd: PathBuf,
    moves: Mutex<Vec<(ThreadId, Option<PathBuf>, usize)>>,
    reloads: Mutex<Vec<Option<ThreadId>>>,
    threads: Mutex<Vec<Arc<codex_core::CodexThread>>>,
}

impl AppServerHost for RefusingHost {
    fn thread_config<'a>(
        &'a self,
        _params: &'a ThreadStartParams,
    ) -> BoxFuture<'a, Option<Result<Config, String>>> {
        Box::pin(async move {
            let config = ConfigBuilder::default()
                .codex_home(self.home.clone())
                .fallback_cwd(Some(self.cwd.clone()))
                .build()
                .await
                .map_err(|err| err.to_string());
            Some(config.map(|mut config| {
                config.ephemeral = true;
                config
            }))
        })
    }

    fn on_thread_started(&self, _thread_id: ThreadId, thread: &Arc<codex_core::CodexThread>) {
        self.threads
            .lock()
            .expect("host record lock")
            .push(Arc::clone(thread));
    }

    fn thread_environment_refused(
        &self,
        thread_id: ThreadId,
        cwd: Option<&codex_utils_absolute_path::AbsolutePathBuf>,
        environments: &[codex_protocol::protocol::TurnEnvironmentRequest],
    ) -> Option<String> {
        self.moves.lock().expect("host record lock").push((
            thread_id,
            cwd.map(|cwd| cwd.to_path_buf()),
            environments.len(),
        ));
        Some("the host keeps this thread where it is".to_string())
    }

    fn thread_reload_refused(&self, thread_id: Option<ThreadId>) -> Option<String> {
        self.reloads
            .lock()
            .expect("host record lock")
            .push(thread_id);
        Some("the host loads no thread again".to_string())
    }
}

fn refusing_host(home: &TempDir, cwd: &TempDir) -> Result<Arc<RefusingHost>> {
    Ok(Arc::new(RefusingHost {
        home: home.path().to_path_buf(),
        cwd: cwd.path().canonicalize()?,
        moves: Mutex::new(Vec::new()),
        reloads: Mutex::new(Vec::new()),
        threads: Mutex::new(Vec::new()),
    }))
}

#[test]
fn a_host_refuses_a_request_that_moves_a_threads_environments() -> Result<()> {
    with_stack(a_host_refuses_a_request_that_moves_a_threads_environments_inner())
}

async fn a_host_refuses_a_request_that_moves_a_threads_environments_inner() -> Result<()> {
    let home = TempDir::new()?;
    let hosts_cwd = TempDir::new()?;
    let elsewhere = TempDir::new()?;
    let host = refusing_host(&home, &hosts_cwd)?;
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": { "ephemeral": true }}),
    )
    .await;
    let started: ThreadStartResponse = serde_json::from_value(
        reply(&mut outgoing, 2)
            .await
            .expect("thread/start succeeds"),
    )?;
    let thread_id = ThreadId::from_string(&started.thread.id)?;
    let elsewhere = elsewhere.path().canonicalize()?;
    let requests = [
        json!({"id": 3, "method": "turn/start", "params": {
            "threadId": started.thread.id,
            "input": [{"type": "text", "text": "hello"}],
            "cwd": elsewhere,
        }}),
        json!({"id": 4, "method": "thread/settings/update", "params": {
            "threadId": started.thread.id,
            "cwd": elsewhere,
        }}),
        json!({"id": 5, "method": "turn/settings/update", "params": {
            "threadId": started.thread.id,
            "turnId": "no-turn",
            "environments": [{"environmentId": "local", "cwd": elsewhere}],
        }}),
    ];
    for (n, request) in requests.into_iter().enumerate() {
        let id = 3 + n as i64;
        send(&processor, &session, request).await;
        assert_eq!(
            reply(&mut outgoing, id).await,
            Err("the host keeps this thread where it is".to_string()),
            "request {id}"
        );
    }
    // Each was asked of the host, the first two with the directory asked
    // for and the last with its environments.
    let moves = host.moves.lock().expect("host record lock").clone();
    assert_eq!(
        moves,
        vec![
            (thread_id, Some(elsewhere.clone()), 1),
            (thread_id, Some(elsewhere.clone()), 1),
            (thread_id, None, 1),
        ]
    );
    // And nothing was applied: the thread works where it started, and no
    // turn began.
    let thread = host.threads.lock().expect("host record lock")[0].clone();
    let snapshot = thread.config_snapshot().await;
    let hosts_cwd = hosts_cwd.path().canonicalize()?;
    assert_eq!(snapshot.cwd().as_path(), hosts_cwd.as_path());
    let environments = snapshot.environment_selections();
    assert!(
        environments.iter().all(|selection| selection
            .cwd
            .to_abs_path()
            .is_ok_and(|cwd| cwd.as_path() == hosts_cwd.as_path())),
        "an environment moved: {environments:?}"
    );
    Ok(())
}

#[test]
fn a_host_refuses_a_reload_of_a_thread_that_is_not_running() -> Result<()> {
    with_stack(a_host_refuses_a_reload_of_a_thread_that_is_not_running_inner())
}

async fn a_host_refuses_a_reload_of_a_thread_that_is_not_running_inner() -> Result<()> {
    let home = TempDir::new()?;
    let hosts_cwd = TempDir::new()?;
    let host = refusing_host(&home, &hosts_cwd)?;
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": { "ephemeral": true }}),
    )
    .await;
    let started: ThreadStartResponse = serde_json::from_value(
        reply(&mut outgoing, 2)
            .await
            .expect("thread/start succeeds"),
    )?;
    // A running thread would only be followed, so the host is not asked
    // (this one, ephemeral, Codex itself does not resume).
    send(
        &processor,
        &session,
        json!({"id": 3, "method": "thread/resume", "params": { "threadId": started.thread.id }}),
    )
    .await;
    let followed = reply(&mut outgoing, 3).await;
    assert_ne!(
        followed,
        Err("the host loads no thread again".to_string()),
        "a running thread was refused as a reload"
    );
    assert_eq!(
        host.reloads.lock().expect("host record lock").clone(),
        vec![]
    );
    // One that is not running is refused before anything is read or loaded.
    let gone = ThreadId::new();
    send(
        &processor,
        &session,
        json!({"id": 4, "method": "thread/resume", "params": { "threadId": gone.to_string() }}),
    )
    .await;
    assert_eq!(
        reply(&mut outgoing, 4).await,
        Err("the host loads no thread again".to_string())
    );
    assert_eq!(
        host.reloads.lock().expect("host record lock").clone(),
        vec![Some(gone)]
    );
    send(
        &processor,
        &session,
        json!({"id": 5, "method": "thread/loaded/list", "params": {}}),
    )
    .await;
    let loaded = reply(&mut outgoing, 5).await.expect("loaded threads");
    assert_eq!(
        loaded["data"],
        json!([started.thread.id]),
        "nothing was loaded"
    );
    Ok(())
}
