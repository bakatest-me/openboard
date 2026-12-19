//! `openboard-server` (or `openboard-server serve`) runs the server; `token add|list|revoke`
//! manages bearer tokens in `$OPENBOARD_DATA/tokens.json`.

use std::process::ExitCode;

use openboard_server::tokens::{Kind, TokenStore};
use openboard_server::{AppState, data_dir, router};

const USAGE: &str = "Usage:
  openboard-server [serve]
  openboard-server token add <name> --kind agent|device
  openboard-server token list
  openboard-server token revoke <name>

Environment: OPENBOARD_DATA (default /data), OPENBOARD_BIND (default 0.0.0.0:8787)";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        [] | ["serve"] => serve(),
        ["token", rest @ ..] => token(rest),
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn token(args: &[&str]) -> Result<(), String> {
    let store = TokenStore::new(&data_dir());
    match args {
        ["add", name, "--kind", kind] => {
            let kind = Kind::parse(kind).ok_or("--kind is agent or device.")?;
            let token = store.add(name, kind)?;
            println!("{token}");
            eprintln!("Token for '{name}' ({}). It is shown once and can't be recovered.", kind.as_str());
            Ok(())
        }
        ["list"] => {
            for entry in store.list()? {
                println!("{}\t{}\tcreated {}", entry.name, entry.kind.as_str(), entry.created_at);
            }
            Ok(())
        }
        ["revoke", name] => {
            if store.revoke(name)? {
                eprintln!("Revoked '{name}'.");
                Ok(())
            } else {
                Err(format!("No token named '{name}'."))
            }
        }
        _ => Err(USAGE.to_string()),
    }
}

#[tokio::main]
async fn serve() -> Result<(), String> {
    let state = AppState::open(&data_dir())?;
    let bind = std::env::var("OPENBOARD_BIND").unwrap_or_else(|_| "0.0.0.0:8787".into());
    let listener = tokio::net::TcpListener::bind(&bind).await.map_err(|error| format!("Can't listen on {bind}: {error}"))?;
    eprintln!("openboard-server listening on {bind}, data in {}", data_dir().display());
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|error| error.to_string())
}
