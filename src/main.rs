use std::{error::Error, path::Path};

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let filter = |level: &str| {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level))
    };
    let host = match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["serve", file] | ["check", file] | ["store", "copy", file, _, _] => {
            match agent_ti_config::load_host(Path::new(file), &agent_ti_config::process_env) {
                Ok(host) => Some(host),
                Err(e) => {
                    eprintln!("agent-ti: {e}");
                    std::process::exit(1);
                }
            }
        }
        _ => None,
    };
    let level = host
        .as_ref()
        .map_or("info", |h| h.log_level.as_str())
        .to_owned();
    tracing_subscriber::fmt()
        .with_env_filter(filter(&level))
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .init();
    if let Err(e) = run(&args, host).await {
        eprintln!("agent-ti: {e}");
        std::process::exit(1);
    }
}
async fn run(
    args: &[String],
    host: Option<agent_ti_config::HostConfig>,
) -> Result<(), Box<dyn Error>> {
    match (args.first().map(String::as_str), host) {
        (Some("serve"), Some(host)) => agent_ti::server::start(host).await?,
        // Only /docs/mcp, for the workspace's docs contract suite.
        (Some("docs"), _) if args.len() == 2 => agent_ti::docs::serve_only(&args[1]).await?,
        (Some("check"), Some(host)) => {
            let client = reqwest::Client::new();
            for agent in agent_ti::agents::load_all(
                &host,
                &client,
                &agent_ti::plugins::PluginCatalog::builtin(),
            )
            .await?
            {
                println!(
                    "{} version={} profiles={:?} plugins={:?}",
                    agent.name,
                    agent.version,
                    agent.config.profiles.keys().collect::<Vec<_>>(),
                    agent.plugins.iter().map(|p| p.name()).collect::<Vec<_>>()
                );
            }
        }
        // One agent's SQLite file into the host's shared Postgres store, with that agent stopped.
        (Some("store"), Some(host)) if args.get(1).map(String::as_str) == Some("copy") => {
            let (agent, file) = (&args[3], Path::new(&args[4]));
            let agent_ti_config::Storage::Postgres { url } = &host.storage else {
                return Err("store copy: the host file's storage.kind must be postgres".into());
            };
            let limits = agent_ti_store::StoreLimits {
                max_sessions_per_tenant: host.limits.max_sessions_per_tenant,
                max_sessions_per_user: u64::MAX,
                max_queued_per_tenant: host.limits.max_queued_per_tenant,
                max_queued_per_session: host.limits.max_queued_per_session,
                max_input_bytes: usize::MAX,
                restart_limit: 3,
            };
            let target = agent_ti_store::AgentStore::open_postgres(url, agent, limits)
                .await
                .map_err(|e| {
                    format!(
                        "store copy: schema {}: {e:?}",
                        agent_ti_store::schema_name(agent)
                    )
                })?;
            let copied = target.copy_from_sqlite(file).await.map_err(|e| match e {
                agent_ti_store::StoreError::Conflict => format!(
                    "store copy: {} is in use, or schema {} already has sessions",
                    file.display(),
                    agent_ti_store::schema_name(agent)
                ),
                e => format!("store copy: {e:?}"),
            })?;
            for (table, rows) in &copied.rows {
                println!("{table} {rows}");
            }
            target.close().await;
        }
        _ => {
            return Err(
                "usage: agent-ti serve <host.json> | check <host.json> | docs <addr> | store copy <host.json> <agent> <file.sqlite>".into(),
            );
        }
    }
    Ok(())
}
