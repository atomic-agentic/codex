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
use codex_protocol::protocol::Event;
use futures::future::BoxFuture;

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

/// The host's registry for the server's threads, if it has one.
pub(crate) fn host_thread_extensions(
    host: &Option<AppServerHostHandle>,
    config: &Config,
    event_sink: &Arc<dyn ExtensionEventSink>,
) -> Option<Arc<ExtensionRegistry<Config>>> {
    host.as_ref()?
        .thread_extensions(config, Arc::clone(event_sink))
}
