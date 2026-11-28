//! `p5_chat SOCKET send SESSION TEXT [TIMEOUT_MS]` prints the acknowledgement
//! and the correlated reply as separate JSON lines. The default timeout is 60s.
//! `p5_chat SOCKET provider SESSION` serves `p5.send` until disconnected.
//! The operator selects the side chat in both modes.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use amused_sdk::{
    BoxFuture, Client, CommandSpec, Connection, InvokeRequest, ParamSpec, Provider,
    ProviderDescription, Role, RpcError,
};
use serde::Deserialize;
use serde_json::{json, Value};

const COMMAND: &str = "p5.send";
const USAGE: &str =
    "usage: p5_chat SOCKET send SESSION TEXT [TIMEOUT_MS] | SOCKET provider SESSION";

struct ChatProvider {
    session: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendText {
    text: String,
}

impl Provider for ChatProvider {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            let mut spec = CommandSpec::new("Send text once to the operator-selected side chat.");
            spec.required
                .insert("text".into(), ParamSpec::new("string", "Text to send"));
            Ok(ProviderDescription {
                commands: [(COMMAND.into(), spec)].into(),
            })
        })
    }

    fn invoke(&self, req: InvokeRequest, client: Client) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            if req.command != COMMAND {
                return Err(RpcError::new(-32601, "unknown command"));
            }
            let args: SendText = serde_json::from_value(req.args)
                .map_err(|e| RpcError::new(-32602, format!("invalid send arguments: {e}")))?;
            let timeout_ms = req
                .timeout_ms
                .ok_or_else(|| RpcError::new(-32602, "missing invocation timeout"))?;
            let send = client.send_chat_text(&self.session, &args.text);
            let ack = tokio::time::timeout(Duration::from_millis(timeout_ms), send)
                .await
                .map_err(|_| RpcError::new(-32603, "outcome_unknown: send deadline expired"))?
                .map_err(|e| RpcError::new(-32603, e.to_string()))?;
            Ok(json!({"message_id": ack.message_id, "session_id": ack.session_id}))
        })
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let socket = PathBuf::from(args.next().ok_or(USAGE)?);
    let strings = args.map(|arg| arg.into_string().map_err(|_| USAGE));
    let args = strings.collect::<Result<Vec<_>, _>>()?;
    match args.as_slice() {
        [mode, session] if mode == "provider" => {
            Connection::connect_provider(
                socket,
                ChatProvider {
                    session: session.clone(),
                },
            )
            .await?
            .wait_closed()
            .await?;
        }
        [mode, session, text, tail @ ..] if mode == "send" && tail.len() <= 1 => {
            let millis = tail
                .first()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(60_000);
            let conn = Connection::connect(socket, Role::Client).await?;
            let turn = conn
                .client()
                .send_chat_turn(session, text, Duration::from_millis(millis))
                .await?;
            println!(
                "{}",
                json!({"type": "ack", "message_id": turn.ack.message_id,
                                  "session_id": turn.ack.session_id})
            );
            let reply = turn.wait().await?;
            println!(
                "{}",
                json!({"type": "reply", "text": reply.text, "message_ids": reply.message_ids})
            );
            conn.close().await;
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
