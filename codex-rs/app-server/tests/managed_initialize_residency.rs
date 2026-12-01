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
use codex_config::LoaderOverrides;
use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_login::default_client::RESIDENCY_HEADER_NAME;
use codex_login::default_client::ResidencyRequirement;
use codex_login::default_client::default_headers;
use codex_login::default_client::set_default_client_residency_requirement;
use codex_model_provider_info::ModelProviderInfo;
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

fn assert_us_residency(phase: &str) -> Result<()> {
    let provider = ModelProviderInfo::create_openai_provider(None).to_api_provider(None)?;
    for headers in [default_headers(), provider.headers] {
        assert_eq!(
            headers
                .get(RESIDENCY_HEADER_NAME)
                .and_then(|header| header.to_str().ok()),
            Some("us"),
            "ordinary US residency {phase}"
        );
    }
    Ok(())
}

// Run in a dedicated test binary because Codex residency is process-wide.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_initialize_preserves_the_existing_residency_header() -> Result<()> {
    let home = tempfile::tempdir()?;
    let loader_overrides = LoaderOverrides::with_managed_config_path_for_tests(
        home.path().join("managed_config.toml"),
    );
    let config = ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .loader_overrides(loader_overrides.clone())
        .without_project_context()
        .build()
        .await?;
    assert_eq!(config.enforce_residency.value(), None);
    let options = AppServerRuntimeOptions {
        host: Some(AppServerHostHandle::new(Arc::new(Host(config)))),
        plugin_startup_tasks: PluginStartupTasks::Skip,
        ..Default::default()
    };
    set_default_client_residency_requirement(Some(ResidencyRequirement::Us));
    assert_us_residency("before managed startup")?;

    let (ready, connector) = oneshot::channel();
    let server = tokio::spawn(run_main_with_managed_local_transport(
        Arg0DispatchPaths {
            codex_self_exe: Some(cargo_bin("codex-app-server")?),
            ..Default::default()
        },
        Default::default(),
        loader_overrides,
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
    assert_us_residency("after managed startup")?;

    let mut previous_connection = None;
    for request_id in [1, 2] {
        let mut connection = timeout(wait, connector.connect())
            .await
            .context("managed connection timed out")??;
        let connection_id = connection.connection_id();
        assert_ne!(previous_connection, Some(connection_id));
        previous_connection = Some(connection_id);
        connection.send(serde_json::from_value(json!({
            "id": request_id,
            "method": "initialize",
            "params": { "clientInfo": { "name": "managed-residency-test", "version": "1" } }
        }))?)?;
        let reply = timeout(wait, connection.receive())
            .await
            .context("managed initialization timed out")?
            .context("managed connection closed before initialization")?;
        assert!(
            matches!(&reply, OutgoingMessage::Response(response) if response.id == RequestId::Integer(request_id)),
            "unexpected initialize reply: {reply:?}"
        );
        assert_us_residency("after managed initialize")?;
    }

    drop(connector);
    timeout(wait, server)
        .await
        .context("managed server shutdown timed out")???;
    assert_us_residency("after managed shutdown")?;
    Ok(())
}
