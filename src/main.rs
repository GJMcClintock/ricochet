use clap::{Parser, Subcommand};
use ricochet::api;
use ricochet::apply;
use ricochet::auth;
use ricochet::config::{self, Cipher, Config};
use ricochet::db;
use ricochet::engine::Engine;
use ricochet::scheduler;
use ricochet::state::{http_client, AppState};
use std::process::ExitCode;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "ricochet",
    version,
    about = "Open-source reverse ETL: Snowflake to Salesforce first"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the API + UI server and scheduler (default)
    Serve,
    /// Print a fresh 32-byte encryption key for RICOCHET_ENCRYPTION_KEY
    GenerateKey,
    /// Create a workspace and print its API token once (hosted/self-host provisioning)
    CreateWorkspace {
        #[arg(long)]
        name: String,
    },
    /// Apply a version-controlled ricochet.yml to a workspace through the API
    Apply {
        /// Path to the YAML config file
        #[arg(short, long, default_value = "ricochet.yml")]
        file: std::path::PathBuf,
        /// Workspace API base URL (http is allowed only for localhost)
        #[arg(
            long,
            env = "RICOCHET_API_URL",
            default_value = "http://127.0.0.1:8080"
        )]
        api_url: String,
        /// Print the create/update plan without changing the workspace
        #[arg(long)]
        dry_run: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command.unwrap_or(Command::Serve) {
        Command::GenerateKey => {
            println!("{}", config::random_encryption_key());
            Ok(())
        }
        Command::CreateWorkspace { name } => create_workspace(&name).await,
        Command::Apply {
            file,
            api_url,
            dry_run,
        } => apply_file(&file, &api_url, dry_run).await,
        Command::Serve => serve().await,
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("ricochet: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn create_workspace(name: &str) -> Result<(), String> {
    if name.trim().is_empty() {
        return Err("workspace name cannot be empty".into());
    }
    let database_url =
        std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required".to_string())?;
    let pool = db::connect(&database_url)
        .await
        .map_err(|e| format!("database connection failed: {e}"))?;
    let (workspace_id, token) = auth::create_workspace(&pool, name)
        .await
        .map_err(|e| format!("could not create workspace: {e}"))?;
    println!("workspace_id: {workspace_id}");
    println!("api_token:    {token}");
    println!("\nStore this token now; only its hash is kept.");
    Ok(())
}

async fn apply_file(file: &std::path::Path, api_url: &str, dry_run: bool) -> Result<(), String> {
    let yaml = std::fs::read_to_string(file)
        .map_err(|e| format!("could not read {}: {e}", file.display()))?;
    let token = std::env::var("RICOCHET_API_TOKEN")
        .map_err(|_| "RICOCHET_API_TOKEN is required (workspace API token)".to_string())?;
    let env: std::collections::HashMap<String, String> = std::env::vars().collect();
    let http = http_client();
    let report = apply::apply_config(&http, api_url, &token, &yaml, &env, dry_run)
        .await
        .map_err(|e| e.to_string())?;
    for line in &report.lines {
        println!("{}", line);
    }
    println!(
        "{}connections: {} created, {} unchanged · syncs: {} created, {} updated, {} unchanged · notifications: {} created, {} updated, {} unchanged",
        if dry_run { "Plan (dry run) — " } else { "" },
        report.created_connections,
        report.unchanged_connections,
        report.created_syncs,
        report.updated_syncs,
        report.unchanged_syncs,
        report.created_notifications,
        report.updated_notifications,
        report.unchanged_notifications
    );
    if dry_run {
        println!("No changes were applied.");
    }
    Ok(())
}

async fn serve() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ricochet=info,tower_http=info".into()),
        )
        .init();

    let config: Config = Config::from_env()?;
    let pool = db::connect(&config.database_url)
        .await
        .map_err(|e| format!("database connection failed: {e}"))?;
    let recovered = db::recover_interrupted_runs(&pool)
        .await
        .map_err(|e| format!("run recovery failed: {e}"))?;
    if recovered > 0 {
        tracing::warn!(recovered, "marked interrupted runs as failed after restart");
    }
    if let Some(token) = &config.bootstrap_api_token {
        let workspace_id = auth::ensure_bootstrap_token(&pool, token)
            .await
            .map_err(|e| format!("bootstrap token setup failed: {e}"))?;
        tracing::info!(%workspace_id, "RICOCHET_API_TOKEN bootstrapped for workspace");
    }
    let http = http_client();
    let engine = Engine::new(
        pool.clone(),
        Cipher::new(config.encryption_key),
        http.clone(),
    );
    let state = AppState {
        pool: pool.clone(),
        engine: engine.clone(),
        cipher: Cipher::new(config.encryption_key),
        http,
        public_url: config.public_url.clone(),
    };
    let app = api::router(state);

    let scheduler_handle = if config.scheduler_enabled {
        let interval = config.scheduler_interval_secs;
        Some(tokio::spawn(async move {
            scheduler::scheduler_loop(pool, engine, interval).await
        }))
    } else {
        None
    };

    let listener = tokio::net::TcpListener::bind(&config.bind_addr)
        .await
        .map_err(|e| format!("could not bind {}: {e}", config.bind_addr))?;
    let local_addr = listener.local_addr().map_err(|e| e.to_string())?;
    tracing::info!(%local_addr, "Ricochet listening");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| format!("server error: {e}"));
    if let Some(handle) = scheduler_handle {
        handle.abort();
    }
    result
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
