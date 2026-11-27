//! Phase 2 interoperability peer for AMuseD.
//!
//! Usage:
//!   cargo run --example interop_provider -- SOCKET [mode]
//!
//! Modes:
//!   rpc        (default) Connect as provider, answer `provider.describe` and
//!              `provider.invoke` (issuing nested `status.get` on the same
//!              connection), and exit 0 when the broker closes cleanly.
//!   fds        Connect as provider, enqueue `transfer.open` p2 ("two") and
//!              p3 ("three"), receive responses in any/reverse order while
//!              skipping unrelated notifications, verify pipe payloads
//!              byte-for-byte, close all FDs, and exit 0.
//!   malformed  Same exchange as `fds`, exiting non-zero (1) when the peer
//!              violates Appendix D FD framing (extra, missing, misplaced,
//!              truncated, or wrong-type/direction FD) after closing all FDs.
//!
//! Exit codes:
//!   0  Requested exchange succeeded cleanly.
//!   1  Connection, protocol, RPC, FD validation, timeout, or payload error.
//!   2  Invalid CLI usage.

use std::collections::BTreeMap;
use std::env;
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use amused_sdk::{
    BoxFuture, Client, ClientConfig, CommandSpec, Connection, InvokeRequest, ParamSpec,
    PendingTransferOpen, Provider, ProviderDescription, Role, RpcError, TransferOpenParams,
};
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;

const DEFAULT_TRANSFER_TIMEOUT_SECS: u64 = 15;

struct InteropProvider;

impl Provider for InteropProvider {
    fn describe(&self, _client: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async move {
            let mut commands = BTreeMap::new();
            let mut spec = CommandSpec::new("Phase 2 interop echo command");
            spec.required.insert(
                "marker".to_owned(),
                ParamSpec::new("string", "Nonempty marker echoed by test.echo"),
            );
            commands.insert("test.echo".to_owned(), spec);
            Ok(ProviderDescription { commands })
        })
    }

    fn invoke(
        &self,
        request: InvokeRequest,
        client: Client,
    ) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            if request.command != "test.echo" {
                return Err(RpcError::new(
                    -32601,
                    format!("unknown command: {}", request.command),
                ));
            }
            let marker = request
                .args
                .get("marker")
                .and_then(Value::as_str)
                .filter(|marker| !marker.is_empty())
                .ok_or_else(|| {
                    RpcError::new(-32602, "test.echo requires nonempty string 'marker'")
                })?;
            let status = client
                .status_get()
                .await
                .map_err(|e| RpcError::new(-32000, format!("nested status.get failed: {e}")))?;
            Ok(json!({
                "status": status,
                "args": request.args,
                "marker": marker,
                "timeout_ms": request.timeout_ms,
            }))
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Rpc,
    Fds,
    Malformed,
}

fn parse_args() -> Result<(PathBuf, Mode), String> {
    let mut args = env::args_os().skip(1);
    let Some(socket_os) = args.next() else {
        return Err("missing required SOCKET argument".to_owned());
    };
    let mode = match args.next() {
        None => Mode::Rpc,
        Some(mode_os) => match mode_os.to_str() {
            Some("rpc") => Mode::Rpc,
            Some("fds") => Mode::Fds,
            Some("malformed") => Mode::Malformed,
            _ => {
                return Err(format!(
                    "unknown mode {mode_os:?} (expected rpc, fds, or malformed)"
                ));
            }
        },
    };
    if args.next().is_some() {
        return Err("too many arguments".to_owned());
    }
    Ok((PathBuf::from(socket_os), mode))
}

fn transfer_timeout() -> Duration {
    env::var("AMUSED_INTEROP_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
        .map(Duration::from_millis)
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_TRANSFER_TIMEOUT_SECS))
}

fn count_open_fds() -> Result<usize, String> {
    std::fs::read_dir("/proc/self/fd")
        .map(|it| it.count())
        .map_err(|e| format!("failed to read /proc/self/fd: {e}"))
}

async fn drain_download(label: &str, open: PendingTransferOpen) -> Result<Vec<u8>, String> {
    let transfer = open
        .await
        .map_err(|e| format!("{label} open failed: {e}"))?;
    if !amused_sdk::wire::is_cloexec(transfer.fd.as_fd())
        .map_err(|e| format!("{label} cloexec check failed: {e}"))?
    {
        return Err(format!("{label} received FD is missing FD_CLOEXEC"));
    }
    let reader = transfer
        .into_pipe_reader()
        .map_err(|e| format!("{label} pipe setup failed: {e}"))?;
    let mut bytes = Vec::new();
    reader
        .take(6)
        .read_to_end(&mut bytes)
        .await
        .map_err(|e| format!("{label} pipe read failed: {e}"))?;
    Ok(bytes)
}

async fn run_rpc(socket: PathBuf) -> Result<(), String> {
    let start_fds = count_open_fds()?;
    let conn = match Connection::connect_provider(&socket, InteropProvider).await {
        Ok(c) => c,
        Err(e) => {
            let end_fds = count_open_fds()?;
            if end_fds != start_fds {
                return Err(format!(
                    "rpc connect/hello failed ({e}) and leaked FDs: baseline={start_fds}, after={end_fds}"
                ));
            }
            return Err(format!("rpc connect/hello failed: {e}"));
        }
    };
    let outcome = conn
        .wait_closed()
        .await
        .map_err(|e| format!("rpc connection failed: {e}"));
    let end_fds = count_open_fds()?;
    if end_fds != start_fds {
        return Err(format!(
            "rpc FD leak detected: baseline={start_fds}, after={end_fds} (outcome={outcome:?})"
        ));
    }
    outcome
}

async fn run_transfers(socket: PathBuf) -> Result<(), String> {
    let start_fds = count_open_fds()?;
    let (notification_tx, mut notification_rx) = tokio::sync::mpsc::channel(16);
    let config = ClientConfig {
        notification_tx: Some(notification_tx),
        ..ClientConfig::default()
    };
    let conn = match Connection::connect_with_config(&socket, Role::Provider, None, config).await {
        Ok(c) => c,
        Err(e) => {
            let end_fds = count_open_fds()?;
            if end_fds != start_fds {
                return Err(format!(
                    "transfer connect/hello failed ({e}) and leaked FDs: baseline={start_fds}, after={end_fds}"
                ));
            }
            return Err(format!("transfer connect/hello failed: {e}"));
        }
    };
    let client = conn.client();

    let timeout = transfer_timeout();
    let outcome: Result<(), String> = tokio::time::timeout(timeout, async {
        let open2 = client
            .start_transfer_open(TransferOpenParams::vm_download("two", None))
            .await
            .map_err(|e| format!("enqueue p2 failed: {e}"))?;
        let open3 = client
            .start_transfer_open(TransferOpenParams::vm_download("three", None))
            .await
            .map_err(|e| format!("enqueue p3 failed: {e}"))?;

        if open2.id() != "p2" || open3.id() != "p3" {
            return Err(format!(
                "unexpected transfer IDs: got {} and {}, expected p2 and p3",
                open2.id(),
                open3.id()
            ));
        }

        // Await both responses and drain each pipe as soon as its open reply arrives,
        // supporting reverse-order replies without stalling full pipes.
        let (bytes2, bytes3) =
            tokio::try_join!(drain_download("p2", open2), drain_download("p3", open3),)?;

        if bytes2 != b"two" {
            return Err(format!(
                "p2 payload mismatch: expected b\"two\", got {:?}",
                String::from_utf8_lossy(&bytes2)
            ));
        }
        if bytes3 != b"three" {
            return Err(format!(
                "p3 payload mismatch: expected b\"three\", got {:?}",
                String::from_utf8_lossy(&bytes3)
            ));
        }

        let mut ended = Vec::new();
        for _ in 0..2 {
            let note = notification_rx
                .recv()
                .await
                .ok_or_else(|| "missing transfer.ended notification".to_owned())?;
            if note.method != "transfer.ended" {
                return Err(format!("unexpected notification: {}", note.method));
            }
            let transfer = note.params.get("transfer").and_then(Value::as_str);
            let status = note.params.get("status").and_then(Value::as_str);
            let bytes = note.params.get("bytes").and_then(Value::as_u64);
            match (transfer, status, bytes) {
                (Some(id), Some("completed"), Some(count))
                    if note.params.get("result").is_some_and(Value::is_object) =>
                {
                    ended.push((id.to_owned(), count))
                }
                _ => return Err(format!("invalid transfer.ended params: {}", note.params)),
            }
        }
        ended.sort();
        if ended != vec![("p2".to_owned(), 3), ("p3".to_owned(), 5)] {
            return Err(format!("transfer.ended mismatch: got {ended:?}"));
        }
        Ok(())
    })
    .await
    .map_err(|_| format!("transfer exchange timed out after {timeout:?}"))
    .and_then(|inner| inner);

    conn.close().await;
    let end_fds = count_open_fds()?;
    if end_fds != start_fds {
        return Err(format!(
            "transfer FD leak detected: baseline={start_fds}, after={end_fds} (outcome={outcome:?})"
        ));
    }
    outcome
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let (socket, mode) = match parse_args() {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("error: {msg}");
            eprintln!("usage: interop_provider SOCKET [rpc|fds|malformed]");
            return ExitCode::from(2);
        }
    };

    let result = match mode {
        Mode::Rpc => run_rpc(socket).await,
        Mode::Fds | Mode::Malformed => run_transfers(socket).await,
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
