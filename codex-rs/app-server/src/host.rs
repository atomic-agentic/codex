//! What a program that embeds the app-server decides for the threads it runs.
//!
//! A host that runs the app-server inside its own process can hand it an
//! [`AppServerHost`] through [`crate::AppServerRuntimeOptions::host`]. Each
//! method answers one question the server otherwise answers for itself, from
//! `CODEX_HOME`, its configuration files and the request. Ordinary transport
//! defaults preserve the server's existing decisions. Managed-local mutations
//! require explicit authority from the host.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::ThreadStartParams;
use codex_core::CodexThread;
use codex_core::NewThread;
use codex_core::StartThreadOptions;
use codex_core::config::Config;
use codex_exec_server::EnvironmentManager;
use codex_extension_api::ExtensionEventSink;
use codex_extension_api::ExtensionRegistry;
use codex_extension_api::UserInstructionsProvider;
use codex_login::AuthManager;
use codex_protocol::ThreadId;
use codex_protocol::approvals::ApplyPatchApprovalRequestEvent;
use codex_protocol::error::CodexErr;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ExecApprovalRequestEvent;
use codex_protocol::protocol::Op;
use codex_protocol::protocol::ReviewDecision;
use codex_thread_store::ThreadStoreError;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

/// In-process access to this app-server's recorded-turn fork operation.
/// Only the embedding host receives this handle.
#[derive(Clone)]
pub struct HostRecordedFork(pub(crate) mpsc::Sender<HostRecordedForkRequest>);

/// A recovered thread and its host's ownership of its idle lifetime.
#[must_use = "keep this handle while the host needs the recovered runtime"]
pub struct HostForkedThread {
    /// The thread running on the same app-server with the host's policy.
    pub thread: NewThread,
    // Only the host-side handle owns a sender. Its drop resumes normal idle unloading.
    pub(crate) _lease: watch::Sender<()>,
}

pub(crate) struct HostRecordedForkLease(pub(crate) watch::Receiver<()>);

pub(crate) struct HostRecordedForkRequest {
    pub(crate) source: ThreadId,
    pub(crate) completed_turn_id: String,
    pub(crate) options: Box<StartThreadOptions>,
    pub(crate) grant: Option<HostRecordedForkGrant>,
    pub(crate) response: oneshot::Sender<Result<HostForkedThread, HostRecordedForkError>>,
}

/// The prepared fork target the host is about to authorize.
pub struct HostRecordedForkTarget {
    /// The actual stored source thread.
    pub source: ThreadId,
    /// The exact completed turn used as the stored source boundary.
    pub completed_turn_id: String,
    /// The destination working directory from the host's runtime options.
    pub destination: PathBuf,
}

/// One-use authorization supplied by the embedding host for an exact fork.
/// The app-server invokes it after preparing the history and before creating
/// the destination. It is never sent over a client transport.
pub type HostRecordedForkGrant =
    Box<dyn FnOnce(HostRecordedForkTarget) -> BoxFuture<'static, Result<(), String>> + Send>;

/// A host-authorized recorded-turn fork could not be returned.
#[derive(Debug, thiserror::Error)]
pub enum HostRecordedForkError {
    /// The server did not accept the request.
    #[error("app-server recorded fork is unavailable")]
    Unavailable,
    /// The reply channel closed. The fork's outcome may be unknown.
    #[error("app-server stopped before returning the recorded fork")]
    ResponseLost,
    /// The recorded input or destination was invalid.
    #[error("{0}")]
    InvalidRequest(String),
    /// The embedding application's authority did not allow the fork.
    #[error("recorded fork authority refused: {0}")]
    AuthorityRefused(String),
    /// The store could not freeze the requested completed history.
    #[error("cannot prepare recorded fork: {0}")]
    Store(#[from] ThreadStoreError),
    /// Codex could not start the destination.
    #[error("cannot start recorded fork: {0}")]
    Start(#[from] CodexErr),
    /// The destination exists, but its app-server listener could not start.
    #[error("cannot observe recorded fork {thread_id}: {message}")]
    Listener {
        thread_id: ThreadId,
        message: String,
    },
}

impl HostRecordedFork {
    /// Fork a stored paginated thread through an exact completed turn using the
    /// host's own runtime options, including its destination working directory.
    /// The destination must use persistent history. Keep the returned handle
    /// while the host needs the runtime independently of client subscriptions.
    /// The host must authorize the source and verify any external checkpoint
    /// before calling. After submission, dropping the future can lose the reply
    /// while the fork still proceeds. Managed-local servers require
    /// [`Self::fork_through_completed_turn_authorized`].
    pub async fn fork_through_completed_turn(
        &self,
        source: ThreadId,
        completed_turn_id: String,
        options: StartThreadOptions,
    ) -> Result<HostForkedThread, HostRecordedForkError> {
        self.submit(source, completed_turn_id, options, None).await
    }

    /// Fork with a one-use permission checked on the server before the
    /// destination is created. The host must verify its current authority
    /// for the exact source, checkpoint and worktree passed to `grant`.
    pub async fn fork_through_completed_turn_authorized(
        &self,
        source: ThreadId,
        completed_turn_id: String,
        options: StartThreadOptions,
        grant: HostRecordedForkGrant,
    ) -> Result<HostForkedThread, HostRecordedForkError> {
        self.submit(source, completed_turn_id, options, Some(grant))
            .await
    }

    async fn submit(
        &self,
        source: ThreadId,
        completed_turn_id: String,
        options: StartThreadOptions,
        grant: Option<HostRecordedForkGrant>,
    ) -> Result<HostForkedThread, HostRecordedForkError> {
        let (response, reply) = oneshot::channel();
        self.0
            .send(HostRecordedForkRequest {
                source,
                completed_turn_id,
                options: Box::new(options),
                grant,
                response,
            })
            .await
            .map_err(|_| HostRecordedForkError::Unavailable)?;
        reply
            .await
            .map_err(|_| HostRecordedForkError::ResponseLost)?
    }
}

/// An approval one of the server's threads waits on, as its host sees it
/// before any client is asked.
#[derive(Clone, Copy, Debug)]
pub enum ThreadApproval<'a> {
    /// A command, or the network access a command needs.
    Command(&'a ExecApprovalRequestEvent),
    /// A file change.
    FileChange(&'a ApplyPatchApprovalRequestEvent),
}

/// A decoded request entering the managed-local host's mutation boundary.
pub struct ManagedLocalRequest<'a> {
    /// The identity allocated by the transport, independent of client data.
    pub connection_id: u64,
    /// The exact RPC, including its request identity and typed parameters.
    pub request: &'a ClientRequest,
}

/// One exact managed-local grant, consumed by Codex at the submission boundary.
pub type ManagedLocalOperationGrant =
    Box<dyn FnOnce() -> BoxFuture<'static, Result<(), String>> + Send>;

/// Decisions an embedding host makes for the app-server's threads.
pub trait AppServerHost: Send + Sync {
    /// The server's own configuration, used instead of the one it would load
    /// from `CODEX_HOME`. Its `codex_home` is then the server's home.
    fn config(&self) -> Option<Config> {
        None
    }

    /// The authentication every thread of the server uses.
    fn auth_manager(&self) -> Option<Arc<AuthManager>> {
        None
    }

    /// The environments threads run their commands in.
    fn environment_manager(&self) -> Option<Arc<EnvironmentManager>> {
        None
    }

    /// The extension registry every thread of the server is built with,
    /// instead of the app-server's own set. `event_sink` carries extension
    /// events to the server's clients.
    fn thread_extensions(
        &self,
        _config: &Config,
        _event_sink: Arc<dyn ExtensionEventSink>,
    ) -> Option<Arc<ExtensionRegistry<Config>>> {
        None
    }

    /// Where threads' global user instructions come from, instead of the
    /// instruction files of the server's home.
    fn user_instructions(&self) -> Option<Arc<dyn UserInstructionsProvider>> {
        None
    }

    /// The configuration for the thread `params` starts, instead of the one
    /// the server derives from its files and the request. `None` derives it
    /// as usual; an error refuses the request with that message.
    fn thread_config<'a>(
        &'a self,
        _params: &'a ThreadStartParams,
    ) -> BoxFuture<'a, Option<Result<Config, String>>> {
        Box::pin(async { None })
    }

    /// Authorize a supported managed-local mutation when the queued RPC starts
    /// handling. Implementations must verify a live application authority for
    /// this connection and request. An error refuses the RPC before it reaches
    /// the operation handler. Ordinary transports never invoke this hook.
    fn authorize_managed_local_request<'a>(
        &'a self,
        _request: ManagedLocalRequest<'a>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Err("managed local mutation needs host authority".to_string()) })
    }

    /// Take the grant for the exact queued managed-local `turn/start`.
    /// Bind it to the connection and decoded request here. The returned
    /// operation must revalidate the current application authority when Codex
    /// consumes it after turn preparation and before calling Core.
    fn prepare_managed_local_turn_start<'a>(
        &'a self,
        _request: ManagedLocalRequest<'a>,
    ) -> BoxFuture<'a, Result<ManagedLocalOperationGrant, String>> {
        Box::pin(async { Err("managed local turn start needs host authority".to_string()) })
    }

    /// Sees every event of every loaded thread, in order, before the server
    /// translates it for its clients. Keep it cheap: it runs on the thread's
    /// event loop.
    fn on_thread_event(&self, _thread_id: ThreadId, _event: &Event) {}

    /// Receives access to the app-server's in-process recorded fork operation
    /// at startup. Return promptly and call the handle from a separate task.
    fn on_recorded_fork_ready(&self, _fork: HostRecordedFork) {}

    /// Sees each thread started by `thread/start` or the in-process recorded
    /// fork operation, before the result is returned, so the host can register
    /// it and control its lifecycle.
    fn on_thread_started(&self, _thread_id: ThreadId, _thread: &Arc<CodexThread>) {}

    /// Whether the server installs its own process-wide tracing subscriber
    /// (its standard-error log, its log database and its feedback buffer)
    /// when the process has none. A host that keeps its own logging answers
    /// no, and then the server writes no log of its own.
    fn installs_tracing(&self) -> bool {
        true
    }

    /// Decides an approval a thread waits on before any client is asked.
    /// `Some` answers it with that decision, and no client is asked; `None`
    /// asks the thread's clients, as without a host. It runs on the thread's
    /// event loop, after [`AppServerHost::on_thread_event`] has seen every
    /// earlier event of the thread.
    fn decide_approval(
        &self,
        _thread_id: ThreadId,
        _approval: ThreadApproval<'_>,
    ) -> Option<ReviewDecision> {
        None
    }

    /// Whether `thread/fork`, or `thread/resume` of a thread that is not
    /// running, is refused, and why: both build the thread's configuration
    /// from the server's files and the request, without
    /// [`AppServerHost::thread_config`]. `thread_id` is the thread the
    /// request names, when it names one by a valid id. `None` lets the
    /// request go on.
    fn thread_reload_refused(&self, _thread_id: Option<ThreadId>) -> Option<String> {
        None
    }

    /// Whether a request that moves the thread `thread_id`'s environments is
    /// refused, and why: `turn/start`, `thread/settings/update` and
    /// `turn/settings/update` with a working directory, workspace roots or
    /// environments. `cwd` is the default environment's working directory
    /// the request asks for, when it names one, and `environments` what each
    /// environment would become. `None` lets the request go on.
    fn thread_environment_refused(
        &self,
        _thread_id: ThreadId,
        _cwd: Option<&codex_utils_absolute_path::AbsolutePathBuf>,
        _environments: &[codex_protocol::protocol::TurnEnvironmentRequest],
    ) -> Option<String> {
        None
    }

    /// The decision a thread's approval takes when a client answers it with
    /// `decision`, for a command, a file change or a command's network
    /// access. The host may narrow it, for example to
    /// [`ReviewDecision::Denied`]; what it returns is what the thread is
    /// told.
    fn client_decision(&self, _thread_id: ThreadId, decision: ReviewDecision) -> ReviewDecision {
        decision
    }
}

/// An [`AppServerHost`] as [`crate::AppServerRuntimeOptions`] holds it: two
/// handles are equal when they hold the same host.
#[derive(Clone)]
pub struct AppServerHostHandle(pub Arc<dyn AppServerHost>);

impl AppServerHostHandle {
    pub fn new(host: Arc<dyn AppServerHost>) -> Self {
        Self(host)
    }
}

impl fmt::Debug for AppServerHostHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AppServerHostHandle(..)")
    }
}

impl PartialEq for AppServerHostHandle {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for AppServerHostHandle {}

impl std::ops::Deref for AppServerHostHandle {
    type Target = dyn AppServerHost;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

/// What the thread is told when the host decides the approval `msg` asks
/// for itself (see [`AppServerHost::decide_approval`]); `None` when `msg`
/// asks for none or the host leaves it to the thread's clients.
pub(crate) fn host_approval(
    host: &AppServerHostHandle,
    thread_id: ThreadId,
    msg: &EventMsg,
) -> Option<Op> {
    match msg {
        EventMsg::ExecApprovalRequest(event) => {
            let decision = host.decide_approval(thread_id, ThreadApproval::Command(event))?;
            Some(Op::ExecApproval {
                id: event.effective_approval_id(),
                turn_id: Some(event.turn_id.clone()),
                decision,
            })
        }
        EventMsg::ApplyPatchApprovalRequest(event) => {
            let decision = host.decide_approval(thread_id, ThreadApproval::FileChange(event))?;
            Some(match decision {
                ReviewDecision::Abort => Op::CancelPatchApproval {
                    id: event.call_id.clone(),
                    turn_id: event.turn_id.clone(),
                },
                decision => Op::PatchApproval {
                    id: event.call_id.clone(),
                    decision,
                },
            })
        }
        _ => None,
    }
}

/// The decision a thread's approval takes when a client answers `decision`
/// (see [`AppServerHost::client_decision`]).
pub(crate) fn host_client_decision(
    host: Option<&(AppServerHostHandle, ThreadId)>,
    decision: ReviewDecision,
) -> ReviewDecision {
    match host {
        Some((host, thread_id)) => host.client_decision(*thread_id, decision),
        None => decision,
    }
}

/// The host's registry for the server's threads, if it has one.
pub(crate) fn host_thread_extensions(
    host: &Option<AppServerHostHandle>,
    config: &Config,
    event_sink: &Arc<dyn ExtensionEventSink>,
) -> Option<Arc<ExtensionRegistry<Config>>> {
    host.as_ref()?
        .thread_extensions(config, Arc::clone(event_sink))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    /// A host that refuses every command approval, cancels every file
    /// change and narrows a client's session approval to a refusal.
    struct Deciding;

    impl AppServerHost for Deciding {
        fn decide_approval(
            &self,
            _thread_id: ThreadId,
            approval: ThreadApproval<'_>,
        ) -> Option<ReviewDecision> {
            Some(match approval {
                ThreadApproval::Command(_) => ReviewDecision::denied("no"),
                ThreadApproval::FileChange(_) => ReviewDecision::Abort,
            })
        }

        fn client_decision(
            &self,
            _thread_id: ThreadId,
            decision: ReviewDecision,
        ) -> ReviewDecision {
            match decision {
                ReviewDecision::ApprovedForSession => ReviewDecision::denied("once only"),
                decision => decision,
            }
        }
    }

    fn command(approval_id: Option<&str>) -> EventMsg {
        EventMsg::ExecApprovalRequest(
            serde_json::from_value(json!({
                "call_id": "call", "approval_id": approval_id, "turn_id": "turn",
                "started_at_ms": 0, "command": ["touch", "a"], "cwd": "/w", "parsed_cmd": [],
            }))
            .expect("an approval request"),
        )
    }

    fn change() -> EventMsg {
        EventMsg::ApplyPatchApprovalRequest(
            serde_json::from_value(json!({
                "call_id": "call", "turn_id": "turn", "started_at_ms": 0, "changes": {},
            }))
            .expect("an approval request"),
        )
    }

    #[test]
    fn a_host_decides_its_threads_approvals_before_any_client() {
        let host = AppServerHostHandle::new(Arc::new(Deciding));
        let thread = ThreadId::new();
        match host_approval(&host, thread, &command(None)) {
            Some(Op::ExecApproval {
                id,
                turn_id,
                decision,
            }) => {
                assert_eq!(id, "call");
                assert_eq!(turn_id.as_deref(), Some("turn"));
                assert_eq!(decision, ReviewDecision::denied("no"));
            }
            other => panic!("{other:?}"),
        }
        match host_approval(&host, thread, &command(Some("sub"))) {
            Some(Op::ExecApproval { id, .. }) => assert_eq!(id, "sub"),
            other => panic!("{other:?}"),
        }
        match host_approval(&host, thread, &change()) {
            Some(Op::CancelPatchApproval { id, turn_id }) => {
                assert_eq!((id.as_str(), turn_id.as_str()), ("call", "turn"));
            }
            other => panic!("{other:?}"),
        }
        assert!(host_approval(&host, thread, &EventMsg::ShutdownComplete).is_none());
    }

    #[test]
    fn without_a_decision_of_the_hosts_clients_are_asked() {
        struct Default;
        impl AppServerHost for Default {}
        let host = AppServerHostHandle::new(Arc::new(Default));
        let thread = ThreadId::new();
        assert!(host_approval(&host, thread, &command(None)).is_none());
        assert!(host_approval(&host, thread, &change()).is_none());
        assert_eq!(
            host_client_decision(Some(&(host, thread)), ReviewDecision::ApprovedForSession),
            ReviewDecision::ApprovedForSession
        );
        assert_eq!(
            host_client_decision(None, ReviewDecision::ApprovedForSession),
            ReviewDecision::ApprovedForSession
        );
    }

    #[test]
    fn a_host_narrows_a_clients_decision() {
        let host = AppServerHostHandle::new(Arc::new(Deciding));
        let thread = ThreadId::new();
        let pair = (host, thread);
        assert_eq!(
            host_client_decision(Some(&pair), ReviewDecision::ApprovedForSession),
            ReviewDecision::denied("once only")
        );
        assert_eq!(
            host_client_decision(Some(&pair), ReviewDecision::Approved),
            ReviewDecision::Approved
        );
    }
}
