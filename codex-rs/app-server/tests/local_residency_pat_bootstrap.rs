#![cfg(unix)]

//! Exercise the proposed holder ordering in a fresh process with local policy and a synthetic PAT.

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use codex_config::LoaderOverrides;
use codex_config::RequirementSource;
use codex_core::config::ConfigBuilder;
use codex_login::AuthManager;
use codex_login::CODEX_ACCESS_TOKEN_ENV_VAR;
use codex_login::default_client::RESIDENCY_HEADER_NAME;
use codex_login::default_client::ResidencyRequirement;
use codex_login::default_client::read_default_client_residency_requirement;
use codex_login::default_client::set_default_client_residency_requirement;
use codex_protocol::auth::AuthMode;
use serde_json::json;
use std::path::Path;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

const PROBE: &str = "CODEX_TEST_LOCAL_RESIDENCY_PAT_CASE";
const TOKEN: &str = "at-fixture-local-residency";
const WHOAMI: &str = "/v1/user-auth-credential/whoami";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_local_policy_precedes_first_pat_whoami() -> Result<()> {
    for (case, requirements) in [
        ("trusted", Some("enforce_residency = 'us'\n")),
        ("malformed", Some("enforce_residency = [")),
        ("unsupported", Some("enforce_residency = 'elsewhere'\n")),
        ("missing", None),
    ] {
        let wire = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(WHOAMI))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "email": null,
                "chatgpt_user_id": "fixture-user",
                "chatgpt_account_id": "fixture-account",
                "chatgpt_plan_type": "enterprise_cbp_automation",
                "chatgpt_account_is_fedramp": false,
            })))
            .mount(&wire)
            .await;

        let scratch = tempfile::tempdir()?;
        let home = scratch.path().canonicalize()?;
        std::fs::write(
            home.join("config.toml"),
            format!(
                r#"cli_auth_credentials_store = "ephemeral"
chatgpt_base_url = "{uri}/backend-api"
model_provider = "loopback"

[model_providers.loopback]
name = "loopback"
base_url = "{uri}/model"
wire_api = "responses"
"#,
                uri = wire.uri(),
            ),
        )?;
        if let Some(requirements) = requirements {
            std::fs::write(home.join("requirements.toml"), requirements)?;
        }

        let mut child = Command::new(std::env::current_exe()?);
        child
            .kill_on_drop(true)
            .args([
                "--ignored",
                "--exact",
                "local_policy_pat_child",
                "--nocapture",
            ])
            .current_dir(&home)
            .env("CODEX_HOME", &home)
            .env(PROBE, case)
            .env(CODEX_ACCESS_TOKEN_ENV_VAR, TOKEN)
            .env("CODEX_AUTHAPI_BASE_URL", wire.uri())
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost");
        for variable in [
            "CODEX_API_KEY",
            "OPENAI_API_KEY",
            "OPENAI_FEDERATION_RULE_ID",
            "OPENAI_IDENTITY_TOKEN_FILE",
            "OPENAI_WORKLOAD_IDENTITY_CONTEXT",
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            child.env_remove(variable);
        }
        let output = timeout(Duration::from_secs(30), child.output())
            .await
            .with_context(|| format!("{case} local policy child timed out"))??;
        let stdout = String::from_utf8_lossy(&output.stdout);
        ensure!(
            output.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{case} local policy child: {}\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
        );

        let requests = wire.received_requests().await.context("capture the wire")?;
        if case == "trusted" {
            let [first] = requests.as_slice() else {
                anyhow::bail!(
                    "trusted holder made {} requests, expected one whoami",
                    requests.len()
                );
            };
            assert_eq!(first.method, http::Method::GET);
            assert_eq!(first.url.path(), WHOAMI);
            assert_eq!(
                first.headers["authorization"].to_str()?,
                format!("Bearer {TOKEN}")
            );
            let residency = first
                .headers
                .get_all(RESIDENCY_HEADER_NAME)
                .iter()
                .map(|header| header.to_str())
                .collect::<std::result::Result<Vec<_>, _>>()?;
            assert_eq!(residency, ["us"]);
        } else {
            assert!(
                requests.is_empty(),
                "{case} policy reached auth or model wire"
            );
        }
    }
    Ok(())
}

async fn hydrate_from_trusted_local_policy(home: &Path) -> Result<()> {
    let mut loader =
        LoaderOverrides::with_managed_config_path_for_tests(home.join("managed_config.toml"));
    loader.system_config_path = Some(home.join("system-config.toml"));
    let config = ConfigBuilder::default()
        .codex_home(home.to_path_buf())
        .loader_overrides(loader)
        .without_project_context()
        .strict_config(/*strict_config*/ true)
        .build()
        .await
        .context("resolve strict local requirements")?;
    let requirement = &config.config_layer_stack.requirements().enforce_residency;
    ensure!(
        matches!(
            requirement.source.as_ref(),
            Some(RequirementSource::SystemRequirementsToml { file })
                if file.as_path() == home.join("requirements.toml").as_path()
        ) && config.enforce_residency.value() == Some(ResidencyRequirement::Us),
        "trusted local US residency is required before PAT hydration",
    );
    config.auth_config().validate()?;

    // Install the policy resolved above before the proposed holder constructs its auth manager.
    set_default_client_residency_requirement(config.enforce_residency.value());
    let auth = AuthManager::shared_from_config_with_auth_modes(
        &config,
        /*enable_codex_api_key_env*/ false,
        vec![AuthMode::PersonalAccessToken],
    )
    .await?;
    let credential = auth.auth_cached().context("hydrate the synthetic PAT")?;
    assert_eq!(credential.auth_mode(), AuthMode::PersonalAccessToken);
    assert_eq!(
        credential.get_account_id().as_deref(),
        Some("fixture-account")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "run by the local policy fixture with subprocess-only environment"]
async fn local_policy_pat_child() -> Result<()> {
    assert_eq!(read_default_client_residency_requirement(), None);
    let home = std::env::current_dir()?;
    let case = std::env::var(PROBE)?;
    let result = hydrate_from_trusted_local_policy(&home).await;
    match case.as_str() {
        "trusted" => result?,
        "malformed" => {
            let error = result.expect_err("malformed local requirements must refuse");
            let detail = format!("{error:#}");
            assert!(
                detail.contains("failed to parse requirements layer"),
                "{detail}"
            );
            assert!(detail.contains("requirements.toml"), "{detail}");
        }
        "unsupported" => {
            let error = result.expect_err("an unsupported residency value must refuse");
            let detail = format!("{error:#}");
            assert!(detail.contains("enforce_residency"), "{detail}");
            assert!(detail.contains("elsewhere"), "{detail}");
        }
        "missing" => {
            let error = result.expect_err("missing local requirements must refuse");
            assert_eq!(
                error.to_string(),
                "trusted local US residency is required before PAT hydration",
            );
        }
        case => anyhow::bail!("unrecognized fixture case {case}"),
    }
    if case != "trusted" {
        assert_eq!(read_default_client_residency_requirement(), None);
    }
    Ok(())
}
