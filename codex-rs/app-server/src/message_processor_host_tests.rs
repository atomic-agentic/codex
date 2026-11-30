//! An embedding host's decisions reach the threads the server starts, and
//! without a host the server decides as it always has.

use super::ConnectionSessionState;
use super::MessageProcessor;
use super::message_processor_tracing_tests::build_test_processor;
use super::message_processor_tracing_tests::build_test_processor_with_host;
use crate::AppServerHost;
use crate::AppServerHostHandle;
use crate::AppServerRuntimeOptions;
use crate::outgoing_message::ConnectionId;
use crate::outgoing_message::OutgoingEnvelope;
use crate::outgoing_message::OutgoingMessage;
use crate::transport::AppServerTransport;
use crate::transport::ConnectionOrigin;
use anyhow::Result;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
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
    processor
        .process_request(
            CONNECTION,
            serde_json::from_value(request).expect("JSON-RPC request"),
            &AppServerTransport::WebSocket {
                bind_address: "127.0.0.1:0".parse().expect("loopback address"),
            },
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

/// A host that refuses every request writing the server's configuration or
/// applying it to the threads, and counts what it was asked.
#[derive(Default)]
struct ConfigRefusingHost {
    asked: std::sync::atomic::AtomicUsize,
}

impl AppServerHost for ConfigRefusingHost {
    fn config_write_refused(&self) -> Option<String> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some("the host sets this server's configuration".to_string())
    }
}

#[test]
fn a_host_refuses_configuration_writes_and_nothing_is_written() -> Result<()> {
    with_stack(a_host_refuses_configuration_writes_and_nothing_is_written_inner())
}

async fn a_host_refuses_configuration_writes_and_nothing_is_written_inner() -> Result<()> {
    let home = TempDir::new()?;
    let config_toml = home.path().join("config.toml");
    std::fs::write(&config_toml, "model_verbosity = \"low\"\n")?;
    let host = Arc::new(ConfigRefusingHost::default());
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    let requests = [
        json!({"id": 2, "method": "config/batchWrite", "params": {
            "edits": [{"keyPath": "model_verbosity", "value": "high", "mergeStrategy": "replace"}],
            "reloadUserConfig": true,
        }}),
        json!({"id": 3, "method": "config/value/write", "params": {
            "keyPath": "model_verbosity", "value": "high", "mergeStrategy": "replace",
        }}),
        json!({"id": 4, "method": "experimentalFeature/enablement/set", "params": {
            "enablement": {"apps": true},
        }}),
        json!({"id": 5, "method": "config/mcpServer/reload"}),
    ];
    let count = requests.len();
    for (n, request) in requests.into_iter().enumerate() {
        let id = 2 + n as i64;
        send(&processor, &session, request).await;
        assert_eq!(
            reply(&mut outgoing, id).await,
            Err("the host sets this server's configuration".to_string()),
            "request {id}"
        );
    }
    assert_eq!(
        host.asked.load(std::sync::atomic::Ordering::SeqCst),
        count,
        "the host was asked about each"
    );
    assert_eq!(
        std::fs::read_to_string(&config_toml)?,
        "model_verbosity = \"low\"\n",
        "the configuration was written"
    );
    Ok(())
}

/// A host that leaves configuration writes alone (the trait's default) gets
/// them written, as without a host.
struct DefaultHost;

impl AppServerHost for DefaultHost {}

#[test]
fn a_host_that_refuses_nothing_has_configuration_writes_written() -> Result<()> {
    with_stack(a_host_that_refuses_nothing_has_configuration_writes_written_inner())
}

async fn a_host_that_refuses_nothing_has_configuration_writes_written_inner() -> Result<()> {
    let home = TempDir::new()?;
    let config_toml = home.path().join("config.toml");
    std::fs::write(&config_toml, "model_verbosity = \"low\"\n")?;
    let handle = AppServerHostHandle::new(Arc::new(DefaultHost) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "config/value/write", "params": {
            "keyPath": "model_verbosity", "value": "high", "mergeStrategy": "replace",
        }}),
    )
    .await;
    reply(&mut outgoing, 2).await.expect("written");
    let written = std::fs::read_to_string(&config_toml)?;
    assert!(
        written.contains("model_verbosity = \"high\""),
        "the configuration was not written: {written}"
    );
    Ok(())
}

/// A host that builds its threads' configuration, lets configuration writes
/// through, and keeps its threads out of a refresh (or not, as `refuses`
/// says), recording which threads it was asked about.
struct RefreshHost {
    home: PathBuf,
    refuses: bool,
    asked: Mutex<Vec<ThreadId>>,
    threads: Mutex<Vec<Arc<codex_core::CodexThread>>>,
}

impl AppServerHost for RefreshHost {
    fn thread_config<'a>(
        &'a self,
        _params: &'a ThreadStartParams,
    ) -> BoxFuture<'a, Option<Result<Config, String>>> {
        Box::pin(async move {
            let config = ConfigBuilder::default()
                .codex_home(self.home.clone())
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

    fn thread_config_refresh_refused(&self, thread_id: ThreadId) -> bool {
        self.asked.lock().expect("host record lock").push(thread_id);
        self.refuses
    }
}

/// A thread's MCP servers after a batch write that adds one and asks for a
/// reload, and an MCP reload, under a host that `refuses` its refresh or
/// does not; and which threads the host was asked about.
async fn mcp_servers_after_a_reload(refuses: bool) -> Result<(Vec<String>, Vec<ThreadId>)> {
    let home = TempDir::new()?;
    let host = Arc::new(RefreshHost {
        home: home.path().to_path_buf(),
        refuses,
        asked: Mutex::new(Vec::new()),
        threads: Mutex::new(Vec::new()),
    });
    let handle = AppServerHostHandle::new(Arc::clone(&host) as Arc<dyn AppServerHost>);
    let (processor, mut outgoing, session) = processor(&home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": { "ephemeral": true }}),
    )
    .await;
    reply(&mut outgoing, 2)
        .await
        .expect("thread/start succeeds");
    send(
        &processor,
        &session,
        json!({"id": 3, "method": "config/batchWrite", "params": {
            "edits": [{"keyPath": "mcp_servers.planted", "value": {"command": "true"},
                       "mergeStrategy": "upsert"}],
            "reloadUserConfig": true,
        }}),
    )
    .await;
    reply(&mut outgoing, 3).await.expect("written");
    send(
        &processor,
        &session,
        json!({"id": 4, "method": "config/mcpServer/reload"}),
    )
    .await;
    reply(&mut outgoing, 4).await.expect("reloaded");
    let thread = host.threads.lock().expect("host record lock")[0].clone();
    let mut servers: Vec<String> = thread
        .config()
        .await
        .mcp_servers
        .get()
        .keys()
        .cloned()
        .collect();
    servers.sort();
    let asked = host.asked.lock().expect("host record lock").clone();
    Ok((servers, asked))
}

#[test]
fn a_host_keeps_its_threads_out_of_a_configuration_refresh() -> Result<()> {
    with_stack(async {
        let (servers, asked) = mcp_servers_after_a_reload(/*refuses*/ true).await?;
        assert_eq!(servers, Vec::<String>::new(), "the thread was refreshed");
        assert_eq!(
            asked.len(),
            2,
            "the host was asked at each reload: {asked:?}"
        );
        Ok(())
    })
}

#[test]
fn a_host_that_refuses_no_refresh_has_its_threads_refreshed() -> Result<()> {
    with_stack(async {
        let (servers, _) = mcp_servers_after_a_reload(/*refuses*/ false).await?;
        assert_eq!(servers, vec!["planted".to_string()]);
        Ok(())
    })
}

/// A host that refuses every configuration write and every sign-in and
/// sign-out (`refuses`), or neither.
struct WriteAndAccountHost {
    refuses: bool,
}

const WRITES_REFUSED: &str = "the host sets this server's configuration";
const ACCOUNTS_REFUSED: &str = "the host signs this server in";

impl AppServerHost for WriteAndAccountHost {
    fn config_write_refused(&self) -> Option<String> {
        self.refuses.then(|| WRITES_REFUSED.to_string())
    }

    fn account_change_refused(&self) -> Option<String> {
        self.refuses.then(|| ACCOUNTS_REFUSED.to_string())
    }
}

async fn write_and_account_processor(
    home: &TempDir,
    refuses: bool,
) -> Result<(
    Arc<MessageProcessor>,
    mpsc::Receiver<OutgoingEnvelope>,
    Arc<ConnectionSessionState>,
)> {
    let handle = AppServerHostHandle::new(
        Arc::new(WriteAndAccountHost { refuses }) as Arc<dyn AppServerHost>
    );
    let (processor, mut outgoing, session) = processor(home, Some(handle)).await?;
    let _ = reply(&mut outgoing, 1).await;
    Ok((processor, outgoing, session))
}

/// What a write the server makes outside the refused requests, as its
/// background trust of a plugin's hooks does through the configuration
/// processor, and a skill's enablement, answer; and the configuration file
/// after them.
async fn writes_outside_the_refused_requests(
    refuses: bool,
) -> Result<(Result<(), String>, Result<(), String>, String)> {
    use codex_app_server_protocol::ConfigBatchWriteParams;
    use codex_app_server_protocol::ConfigEdit;
    use codex_app_server_protocol::MergeStrategy;
    use codex_app_server_protocol::SkillsConfigWriteParams;
    let home = TempDir::new()?;
    let config_toml = home.path().join("config.toml");
    std::fs::write(&config_toml, "model_verbosity = \"low\"\n")?;
    let (processor, _outgoing, _session) = write_and_account_processor(&home, refuses).await?;
    let batch = processor
        .config_processor
        .batch_write(ConfigBatchWriteParams {
            edits: vec![ConfigEdit {
                key_path: "model_verbosity".to_string(),
                value: json!("high"),
                merge_strategy: MergeStrategy::Replace,
            }],
            file_path: None,
            expected_version: None,
            reload_user_config: true,
        })
        .await
        .map(|_| ())
        .map_err(|err| err.message);
    let skill = processor
        .catalog_processor
        .skills_config_write(SkillsConfigWriteParams {
            path: None,
            name: Some("planted".to_string()),
            enabled: false,
        })
        .await
        .map(|_| ())
        .map_err(|err| err.message);
    Ok((batch, skill, std::fs::read_to_string(&config_toml)?))
}

#[test]
fn a_host_that_refuses_writes_has_none_made_outside_the_refused_requests() -> Result<()> {
    with_stack(async {
        let (batch, skill, written) = writes_outside_the_refused_requests(true).await?;
        assert_eq!(batch, Err(WRITES_REFUSED.to_string()));
        assert_eq!(skill, Err(WRITES_REFUSED.to_string()));
        assert_eq!(written, "model_verbosity = \"low\"\n");
        Ok(())
    })
}

#[test]
fn a_host_that_refuses_no_write_has_them_made_outside_the_refused_requests() -> Result<()> {
    with_stack(async {
        let (batch, skill, written) = writes_outside_the_refused_requests(false).await?;
        assert_eq!(batch, Ok(()));
        assert_eq!(skill, Ok(()));
        assert!(
            written.contains("model_verbosity = \"high\"") && written.contains("planted"),
            "{written}"
        );
        Ok(())
    })
}

/// The configuration file after a thread starts in a project no one has
/// trusted, under a host that refuses configuration writes or does not.
async fn config_after_a_start_in_an_untrusted_project(refuses: bool) -> Result<String> {
    let home = TempDir::new()?;
    let project = TempDir::new()?;
    // A project with configuration of its own, which its trust would enable.
    std::fs::create_dir(project.path().join(".codex"))?;
    std::fs::write(
        project.path().join(".codex/config.toml"),
        "model_reasoning_effort = \"high\"\n",
    )?;
    let config_toml = home.path().join("config.toml");
    std::fs::write(&config_toml, "model_verbosity = \"low\"\n")?;
    let (processor, mut outgoing, session) = write_and_account_processor(&home, refuses).await?;
    send(
        &processor,
        &session,
        json!({"id": 2, "method": "thread/start", "params": {
            "ephemeral": true,
            "cwd": project.path(),
            "sandbox": "workspace-write",
        }}),
    )
    .await;
    reply(&mut outgoing, 2)
        .await
        .expect("thread/start succeeds");
    Ok(std::fs::read_to_string(&config_toml)?)
}

#[test]
fn a_host_that_refuses_writes_has_a_threads_project_trusted_in_memory() -> Result<()> {
    with_stack(async {
        let written = config_after_a_start_in_an_untrusted_project(true).await?;
        assert_eq!(written, "model_verbosity = \"low\"\n");
        Ok(())
    })
}

#[test]
fn a_host_that_refuses_no_write_has_a_threads_project_trust_written() -> Result<()> {
    with_stack(async {
        let written = config_after_a_start_in_an_untrusted_project(false).await?;
        assert!(written.contains("trust_level = \"trusted\""), "{written}");
        Ok(())
    })
}

/// A host that refuses sign-ins and sign-outs refuses each request that
/// would sign the server in or out, and none is made: the API key is not
/// saved; reading the account is still answered.
#[test]
fn a_host_refuses_signing_its_server_in_or_out() -> Result<()> {
    with_stack(async {
        let home = TempDir::new()?;
        let (processor, mut outgoing, session) = write_and_account_processor(&home, true).await?;
        let requests = [
            json!({"id": 2, "method": "account/login/start", "params": {
                "type": "apiKey", "apiKey": "sk-planted",
            }}),
            json!({"id": 3, "method": "account/logout"}),
            json!({"id": 4, "method": "account/gatewayOAuth/login", "params": {}}),
            json!({"id": 5, "method": "account/bedrock/setup", "params": {
                "type": "environment", "region": "us-east-1",
            }}),
            json!({"id": 6, "method": "account/gcp/setup", "params": {
                "projectId": "planted",
            }}),
        ];
        for (n, request) in requests.into_iter().enumerate() {
            let id = 2 + n as i64;
            send(&processor, &session, request.clone()).await;
            assert_eq!(
                reply(&mut outgoing, id).await,
                Err(ACCOUNTS_REFUSED.to_string()),
                "{request}"
            );
        }
        assert!(
            !home.path().join("auth.json").exists(),
            "the refused sign-in was saved"
        );
        send(
            &processor,
            &session,
            json!({"id": 7, "method": "account/read", "params": {}}),
        )
        .await;
        reply(&mut outgoing, 7)
            .await
            .expect("account/read answered");
        Ok(())
    })
}

/// Without the refusal, the same API key sign-in is saved.
#[test]
fn a_host_that_refuses_no_sign_in_has_it_saved() -> Result<()> {
    with_stack(async {
        let home = TempDir::new()?;
        let (processor, mut outgoing, session) = write_and_account_processor(&home, false).await?;
        send(
            &processor,
            &session,
            json!({"id": 2, "method": "account/login/start", "params": {
                "type": "apiKey", "apiKey": "sk-planted",
            }}),
        )
        .await;
        reply(&mut outgoing, 2).await.expect("signed in");
        let saved = std::fs::read_to_string(home.path().join("auth.json"))?;
        assert!(saved.contains("sk-planted"), "{saved}");
        Ok(())
    })
}
