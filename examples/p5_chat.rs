//! `p5_chat SOCKET send SESSION TEXT [TIMEOUT_MS]` prints the acknowledgement
//! and the correlated reply as separate JSON lines. The default timeout is 60s.
//! `p5_chat SOCKET stream (SESSION|--main) TEXT [TIMEOUT_MS]` prints the
//! acknowledgement, reply updates and one terminal line in the NDJSON form of
//! `amused sdk chat send --stream`. The acknowledgement carries only the
//! checked fields. A failure before it prints `outcome_unknown` or `not_sent`.
//! After it, an interruption other than termination prints `unavailable`, and
//! a limit or protocol failure prints `failed`. The CLI codes differ there.
//! `p5_chat SOCKET provider SESSION` serves `p5.send` until disconnected.
//! The operator selects the destination in every mode.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use amused_sdk::{
    BoxFuture, ChatError, ChatSendError, ChatTurnError, Client, CommandSpec, Connection,
    InvokeRequest, MediaDestination, MessageState, ParamSpec, Provider, ProviderDescription, Role,
    RpcError, TurnEnd, TurnView,
};
use serde::Deserialize;
use serde_json::{json, Value};

const COMMAND: &str = "p5.send";
const USAGE: &str = "usage: p5_chat SOCKET send SESSION TEXT [TIMEOUT_MS] \
| SOCKET stream (SESSION|--main) TEXT [TIMEOUT_MS] | SOCKET provider SESSION";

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

fn state_name(state: MessageState) -> &'static str {
    match state {
        MessageState::Streaming => "streaming",
        MessageState::Done => "done",
        MessageState::Final => "final",
        MessageState::Withheld => "withheld",
        MessageState::Retracted => "retracted",
    }
}

/// Print each message whose revision changed. The first line for a message
/// carries `text`; later lines carry `append` while the text only grows.
fn print_updates(view: &TurnView, printed: &mut HashMap<String, (u64, String)>) {
    for message in &view.messages {
        let last = printed.get(&message.id);
        if last.is_some_and(|(rev, _)| *rev == message.rev) {
            continue;
        }
        let mut line = json!({"type": "update", "message_id": message.id, "rev": message.rev,
                              "state": state_name(message.state), "bound": message.bound});
        match last.and_then(|(_, text)| message.text.strip_prefix(text.as_str())) {
            Some(tail) => line["append"] = json!(tail),
            None => line["text"] = json!(message.text),
        }
        println!("{line}");
        printed.insert(message.id.clone(), (message.rev, message.text.clone()));
    }
}

fn end_line(view: &TurnView, end: &TurnEnd) -> Value {
    let retracted = view
        .messages
        .iter()
        .find(|m| m.state == MessageState::Retracted);
    match end {
        TurnEnd::Completed => unreachable!("the reply line reports completion"),
        TurnEnd::Interrupted(ChatError::SlowConsumer) => {
            json!({"type": "error", "error": "terminated", "reason": "slow_consumer"})
        }
        TurnEnd::Interrupted(ChatError::Terminated { reason, .. }) => {
            json!({"type": "error", "error": "terminated", "reason": reason})
        }
        TurnEnd::Interrupted(other) => {
            json!({"type": "error", "error": "unavailable", "detail": other.to_string()})
        }
        TurnEnd::TimedOut { gap_possible } => {
            let mut line = json!({"type": "error", "error": "timeout"});
            if *gap_possible {
                line["gap"] = json!(true);
            }
            line
        }
        TurnEnd::Incomplete => json!({"type": "error", "error": "incomplete"}),
        TurnEnd::Failed(detail) if retracted.is_some() => {
            json!({"type": "error", "error": "attribution_conflict",
                   "message_id": retracted.map(|m| &m.id), "detail": detail})
        }
        TurnEnd::Failed(detail) => json!({"type": "error", "error": "failed", "detail": detail}),
    }
}

async fn stream(
    client: Client,
    to: MediaDestination,
    text: &str,
    timeout: Duration,
) -> Result<bool, Box<dyn std::error::Error>> {
    let turn = match client.start_chat_turn(&to, text, timeout).await {
        Ok(turn) => turn,
        Err(err) => {
            let code = match err {
                ChatTurnError::Send(ChatSendError::OutcomeUnknown(_)) => "outcome_unknown",
                _ => "not_sent",
            };
            println!(
                "{}",
                json!({"type": "error", "error": code, "detail": err.to_string()})
            );
            return Ok(false);
        }
    };
    println!(
        "{}",
        json!({"type": "ack", "ack": {"message_id": turn.ack.message_id,
               "session_id": turn.ack.session_id,
               "reply_to_message_id": turn.ack.reply_to_message_id}})
    );
    let mut updates = turn.updates();
    let mut printed = HashMap::new();
    while let Some(view) = updates.changed().await {
        print_updates(&view, &mut printed);
        match &view.end {
            None => continue,
            Some(TurnEnd::Completed) => {
                let reply = turn.wait().await?;
                println!(
                    "{}",
                    json!({"type": "reply", "reply": reply.text, "message_ids": reply.message_ids})
                );
                return Ok(true);
            }
            Some(end) => {
                println!("{}", end_line(&view, end));
                return Ok(false);
            }
        }
    }
    Err("turn updates closed without a result".into())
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
        [mode, dest, text, tail @ ..] if mode == "stream" && tail.len() <= 1 => {
            let millis = tail
                .first()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(60_000);
            let to = if dest == "--main" {
                MediaDestination::Main
            } else {
                MediaDestination::SideChat(dest.clone())
            };
            let conn = Connection::connect(socket, Role::Client).await?;
            let completed = stream(conn.client(), to, text, Duration::from_millis(millis)).await?;
            conn.close().await;
            if !completed {
                return Err("turn did not complete".into());
            }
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
