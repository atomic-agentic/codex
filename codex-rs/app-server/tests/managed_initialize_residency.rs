#![cfg(unix)]

use anyhow::Context;
use anyhow::Result;
use codex_app_server::AppServerHost;
use codex_app_server::AppServerHostHandle;
use codex_app_server::AppServerRuntimeOptions;
use codex_app_server::PluginStartupTasks;
use codex_app_server::run_main_with_managed_local_transport;
use codex_app_server_protocol::RequestId;
use codex_app_server_transport::OutgoingMessage;
use codex_arg0::Arg0DispatchPaths;
use codex_config::Constrained;
use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_login::default_client::RESIDENCY_HEADER_NAME;
use codex_login::default_client::ResidencyRequirement;
use codex_login::default_client::default_headers;
use codex_login::default_client::set_default_client_residency_requirement;
use codex_protocol::protocol::SessionSource;
use codex_utils_cargo_bin::cargo_bin;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;

struct Host(Config);

impl AppServerHost for Host {
    fn config(&self) -> Option<Config> {
        Some(self.0.clone())
    }
}

// Run in a dedicated test binary because Codex residency is process-wide.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_initialize_preserves_the_existing_residency_header() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut config = ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .build()
        .await?;
    config.enforce_residency = Constrained::allow_any(None);
    let options = AppServerRuntimeOptions {
        host: Some(AppServerHostHandle::new(Arc::new(Host(config)))),
        plugin_startup_tasks: PluginStartupTasks::Skip,
        ..Default::default()
    };
    let (ready, connector) = oneshot::channel();
    let server = tokio::spawn(run_main_with_managed_local_transport(
        Arg0DispatchPaths {
            codex_self_exe: Some(cargo_bin("codex-app-server")?),
            ..Default::default()
        },
        Default::default(),
        Default::default(),
        /*strict_config*/ true,
        /*default_analytics_enabled*/ false,
        SessionSource::Cli,
        options,
        ready,
    ));
    let wait = Duration::from_secs(30);
    let connector = match timeout(wait, connector).await {
        Ok(Ok(connector)) => connector,
        Ok(Err(error)) => {
            server
                .await
                .context("managed server task failed during startup")?
                .context("managed server startup failed")?;
            return Err(error).context("managed server exited without sending its connector");
        }
        Err(error) => {
            server.abort();
            return Err(error).context("managed server startup timed out");
        }
    };

    // Set an effective requirement after startup so the managed connection
    // must preserve a value different from its host's initialization config.
    set_default_client_residency_requirement(Some(ResidencyRequirement::Us));
    assert_eq!(default_headers()[RESIDENCY_HEADER_NAME], "us");

    let mut connection = connector.connect().await?;
    connection.send(serde_json::from_value(json!({
        "id": 1,
        "method": "initialize",
        "params": { "clientInfo": { "name": "managed-residency-test", "version": "1" } }
    }))?)?;
    let reply = timeout(wait, connection.receive())
        .await
        .context("managed initialization timed out")?
        .context("managed connection closed before initialization")?;
    assert!(
        matches!(&reply, OutgoingMessage::Response(response) if response.id == RequestId::Integer(1)),
        "unexpected initialize reply: {reply:?}"
    );
    assert_eq!(
        default_headers()
            .get(RESIDENCY_HEADER_NAME)
            .and_then(|header| header.to_str().ok()),
        Some("us")
    );

    drop(connection);
    drop(connector);
    timeout(wait, server)
        .await
        .context("managed server shutdown timed out")???;
    Ok(())
}
