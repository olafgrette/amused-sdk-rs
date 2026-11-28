//! Run as `p4_provider SOCKET [--until-stdin-eof]`. Stdout is the acceptance
//! harness's private NDJSON record of invocations and results on this connection.

use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;

use amused_sdk::{
    BoxFuture, Client, CommandSpec, Connection, InvokeRequest, ParamSpec, Provider,
    ProviderDescription, RpcError,
};
use serde::Deserialize;
use serde_json::{json, Value};

const COMMAND: &str = "p4.probe";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Probe {
    challenge: String,
}

struct Witness;

fn record(event: Value) -> Result<(), RpcError> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{event}")
        .and_then(|()| stdout.flush())
        .map_err(|e| RpcError::new(-32603, format!("cannot record invocation: {e}")))
}

impl Provider for Witness {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            let mut spec = CommandSpec::new("Echo a challenge and issue a fresh random receipt.");
            spec.required.insert(
                "challenge".into(),
                ParamSpec::new("string", "Challenge to echo verbatim"),
            );
            Ok(ProviderDescription {
                commands: [(COMMAND.into(), spec)].into(),
            })
        })
    }

    fn invoke(&self, req: InvokeRequest, _: Client) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            record(json!({"request": req.raw}))?;
            if req.command != COMMAND {
                return Err(RpcError::new(-32601, "unknown command"));
            }
            let probe: Probe = serde_json::from_value(req.args)
                .map_err(|e| RpcError::new(-32602, format!("invalid probe arguments: {e}")))?;
            let mut random = [0u8; 16];
            File::open("/dev/urandom")
                .and_then(|mut file| file.read_exact(&mut random))
                .map_err(|e| RpcError::new(-32603, format!("cannot generate receipt: {e}")))?;
            let result = json!({
                "challenge": probe.challenge,
                "receipt": format!("{:032x}", u128::from_be_bytes(random)),
            });
            record(json!({"result": result}))?;
            Ok(result)
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    const USAGE: &str = "usage: p4_provider SOCKET [--until-stdin-eof]";
    let mut args = std::env::args_os().skip(1);
    let socket = PathBuf::from(args.next().ok_or(USAGE)?);
    let serve = async {
        Connection::connect_provider(socket, Witness)
            .await?
            .wait_closed()
            .await
    };
    match args.next() {
        None => serve.await?,
        Some(arg) if arg == "--until-stdin-eof" && args.next().is_none() => {
            // The pipe closes even if the harness dies before its cleanup runs.
            let (tx, rx) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || {
                let _ = tx.send(io::copy(&mut io::stdin().lock(), &mut io::sink()));
            });
            tokio::select! {
                result = serve => result?,
                eof = rx => { eof??; }
            }
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}
