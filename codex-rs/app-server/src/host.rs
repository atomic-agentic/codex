//! What a program that embeds the app-server decides for the threads it runs.
//!
//! A host that runs the app-server inside its own process can hand it an
//! [`AppServerHost`] through [`crate::AppServerRuntimeOptions::host`]. Each
//! method answers one question the server otherwise answers for itself, from
//! `CODEX_HOME`, its configuration files and the request; every default
//! answers "decide as you would without a host", so a host overrides only
//! what it owns.

use std::fmt;
use std::sync::Arc;

use codex_app_server_protocol::ThreadStartParams;
use codex_core::CodexThread;
use codex_core::config::Config;
use codex_exec_server::EnvironmentManager;
use codex_extension_api::ExtensionEventSink;
use codex_extension_api::ExtensionRegistry;
use codex_extension_api::UserInstructionsProvider;
use codex_login::AuthManager;
use codex_protocol::ThreadId;
use codex_protocol::approvals::ApplyPatchApprovalRequestEvent;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ExecApprovalRequestEvent;
use codex_protocol::protocol::Op;
use codex_protocol::protocol::ReviewDecision;
use futures::future::BoxFuture;

/// An approval one of the server's threads waits on, as its host sees it
/// before any client is asked.
#[derive(Clone, Copy, Debug)]
pub enum ThreadApproval<'a> {
    /// A command, or the network access a command needs.
    Command(&'a ExecApprovalRequestEvent),
    /// A file change.
    FileChange(&'a ApplyPatchApprovalRequestEvent),
}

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

    /// Sees every event of every loaded thread, in order, before the server
    /// translates it for its clients. Keep it cheap: it runs on the thread's
    /// event loop.
    fn on_thread_event(&self, _thread_id: ThreadId, _event: &Event) {}

    /// Sees each thread `thread/start` starts, before the request is answered,
    /// so the host can interrupt it or shut it down itself, as it could a
    /// thread it started without the server.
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

    /// Whether a request that writes the server's configuration, or applies
    /// configuration to the server's threads, is refused, and why: writing a
    /// value or a batch of them (`config/value/write`, `config/batchWrite`),
    /// enabling an experimental feature, writing a model provider's or the
    /// skills' configuration, setting extra skill roots, installing,
    /// uninstalling, reconciling or checking out a plugin, adding, removing or
    /// upgrading a marketplace, importing another agent's configuration, and
    /// refreshing the threads' MCP servers. A refused request writes nothing
    /// and reloads nothing; its client gets the reason. While it answers
    /// `Some`, the server's configuration writes are refused whatever
    /// request or task makes them, not only these requests: every write of
    /// its user configuration (`config.toml` in its Codex home) through its
    /// configuration manager, such as a provider's setup, a sign-out's
    /// clearing of a provider, or a plugin's hooks trusted in the background;
    /// a skill's enablement; and a thread's project trusted on its start,
    /// which is kept in memory for that thread instead. What a thread's own
    /// tools write (an MCP tool's approval remembered, a Windows sandbox's
    /// setup) is outside this. `None` lets it go on.
    fn config_write_refused(&self) -> Option<String> {
        None
    }

    /// Whether a request that signs the server in or out is refused, and
    /// why: starting a sign-in (`account/login/start`), a gateway's OAuth
    /// sign-in (`account/gatewayOAuth/login`), signing out
    /// (`account/logout`), and setting up Amazon Bedrock or Google Cloud
    /// (`account/bedrock/setup`, `account/gcp/setup`). A refused request
    /// signs nothing in or out and writes nothing; its client gets the
    /// reason. Reading the account (`account/read`) is never refused. `None`
    /// lets it go on.
    fn account_change_refused(&self) -> Option<String> {
        None
    }

    /// Whether the thread `thread_id` is left as it is when the server loads
    /// configuration again into its threads: after a configuration write
    /// that asks for it, an experimental feature's enablement or a plugin
    /// install, an MCP reload, or a sign-in or sign-out. `true` leaves the
    /// thread's configuration, its MCP servers included, unrefreshed; `false`
    /// refreshes it, as without a host.
    fn thread_config_refresh_refused(&self, _thread_id: ThreadId) -> bool {
        false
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
