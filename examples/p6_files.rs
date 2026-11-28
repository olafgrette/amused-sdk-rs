//! `p6_files SOCKET provider SIDE_SESSION VM_PATH NEW_OUTPUT LOCAL_PNG TEXT`
//! serves `p6.files`. Invoke it with `{"source":{"vm_path":"..."}}` to download
//! the selected fixture and post one text-plus-image message to the side chat.
//! The provider prints the invocation and its receipts as separate JSON lines.

use std::error::Error;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use amused_sdk::{
    BoxFuture, Client, CommandSpec, Connection, InvokeRequest, MediaDestination, ParamSpec,
    Provider, ProviderDescription, Role, RpcError, TransferError, TransferOpenParams,
    TransferReceipt,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::time::{timeout_at, Instant};

type AnyError = Box<dyn Error + Send + Sync>;
const TIMEOUT: Duration = Duration::from_secs(60);
const COMMAND: &str = "p6.files";
const USAGE: &str = "usage: p6_files SOCKET upload VM_PATH LOCAL_INPUT
       p6_files SOCKET download VM_PATH NEW_OUTPUT
       p6_files SOCKET image SIDE_SESSION LOCAL_PNG TEXT
       p6_files SOCKET voice SIDE_SESSION LOCAL_WAV
       p6_files SOCKET tts MESSAGE_ID NEW_OUTPUT
       p6_files SOCKET cancel-download VM_PATH
       p6_files SOCKET provider SIDE_SESSION VM_PATH NEW_OUTPUT LOCAL_PNG TEXT";

fn receipt(r: TransferReceipt) -> Value {
    json!({"bytes": r.bytes, "result": r.result})
}

struct UploadSource {
    file: File,
    size: u64,
}

impl UploadSource {
    async fn open(path: &str, deadline: Instant) -> Result<Self, AnyError> {
        // A FIFO without a writer would block Tokio's file-open worker, even
        // after its caller timed out. Follow symlinks and check the opened FD.
        let mut options = File::options();
        options
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
        let file = timeout_at(deadline, options.open(path)).await??;
        let info = timeout_at(deadline, file.metadata()).await??;
        if !info.is_file() {
            return Err("input must be a regular file".into());
        }
        Ok(Self {
            file,
            size: info.len(),
        })
    }

    async fn upload(
        mut self,
        client: &Client,
        params: TransferOpenParams,
        deadline: Instant,
    ) -> Result<Value, AnyError> {
        Ok(receipt(
            client
                .upload_from(params, &mut self.file, deadline - Instant::now())
                .await?,
        ))
    }
}

async fn image(
    client: &Client,
    session: &str,
    source: UploadSource,
    text: &str,
    deadline: Instant,
) -> Result<Value, AnyError> {
    let params = TransferOpenParams::chat_image(session, text, "image/png", Some(source.size));
    source.upload(client, params, deadline).await
}

async fn download(
    client: &Client,
    params: TransferOpenParams,
    path: &str,
    deadline: Instant,
) -> Result<Value, AnyError> {
    Ok(receipt(
        client
            .download_to_path(params, Path::new(path), deadline - Instant::now())
            .await?,
    ))
}

struct Witness {
    session: String,
    vm_path: String,
    output: String,
    png: String,
    text: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DownloadArgs {
    source: VmSource,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VmSource {
    vm_path: String,
}

impl Provider for Witness {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            let mut spec = CommandSpec::new(
                "Download the selected VM fixture and send a PNG with text to the selected side chat.",
            );
            spec.required.insert(
                "source".into(),
                ParamSpec::new(
                    "object",
                    "An object with the relative VM fixture path in vm_path",
                ),
            );
            spec.timeout_ms = Some(60_000);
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
            let args: DownloadArgs = serde_json::from_value(req.args)
                .map_err(|e| RpcError::new(-32602, format!("invalid source: {e}")))?;
            if args.source.vm_path != self.vm_path {
                return Err(RpcError::new(
                    -32602,
                    "source does not match the configured VM path",
                ));
            }
            let millis = req
                .timeout_ms
                .ok_or_else(|| RpcError::new(-32602, "missing timeout_ms"))?;
            let deadline = Instant::now() + TIMEOUT.min(Duration::from_millis(millis));
            println!("{}", json!({"type": "invoke", "command": COMMAND}));
            let png = UploadSource::open(&self.png, deadline)
                .await
                .map_err(|e| RpcError::new(-32603, e.to_string()))?;
            let params = TransferOpenParams::vm_download(args.source.vm_path, None);
            let downloaded = download(&client, params, &self.output, deadline)
                .await
                .map_err(|e| RpcError::new(-32603, e.to_string()))?;
            let sent = image(&client, &self.session, png, &self.text, deadline)
                .await
                .map_err(|e| RpcError::new(-32603, e.to_string()))?;
            let result = json!({"download": downloaded, "image": sent});
            println!("{}", json!({"type": "result", "result": result}));
            Ok(result)
        })
    }
}

async fn run() -> Result<(), AnyError> {
    let mut args = std::env::args_os().skip(1);
    let socket = args.next().ok_or(USAGE)?;
    let args = args
        .map(|arg| arg.into_string().map_err(|_| USAGE))
        .collect::<Result<Vec<_>, _>>()?;
    if let [mode, session, vm_path, output, png, text] = args.as_slice() {
        if mode == "provider" {
            let provider = Witness {
                session: session.clone(),
                vm_path: vm_path.clone(),
                output: output.clone(),
                png: png.clone(),
                text: text.clone(),
            };
            Connection::connect_provider(socket, provider)
                .await?
                .wait_closed()
                .await?;
            return Ok(());
        }
    }
    let conn = Connection::connect(socket, Role::Client).await?;
    let client = conn.client();
    let deadline = Instant::now() + TIMEOUT;
    let result = match args.as_slice() {
        [op, vm, path] if op == "upload" => {
            let source = UploadSource::open(path, deadline).await?;
            let params = TransferOpenParams::vm_upload(vm, Some(source.size));
            source.upload(&client, params, deadline).await?
        }
        [op, vm, output] if op == "download" => {
            download(
                &client,
                TransferOpenParams::vm_download(vm, None),
                output,
                deadline,
            )
            .await?
        }
        [op, session, png, text] if op == "image" => {
            let source = UploadSource::open(png, deadline).await?;
            image(&client, session, source, text, deadline).await?
        }
        [op, session, wav] if op == "voice" => {
            let source = UploadSource::open(wav, deadline).await?;
            let params = TransferOpenParams::ChatVoice {
                destination: MediaDestination::SideChat(session.clone()),
                text: None,
                device: None,
                output_modality: None,
                expected_bytes: Some(source.size),
            };
            source.upload(&client, params, deadline).await?
        }
        [op, message_id, output] if op == "tts" => {
            download(
                &client,
                TransferOpenParams::ChatTts {
                    message_id: message_id.clone(),
                    expected_bytes: None,
                },
                output,
                deadline,
            )
            .await?
        }
        [op, vm] if op == "cancel-download" => {
            let mut transfer = client
                .begin_transfer(TransferOpenParams::vm_download(vm, None), deadline)
                .await?;
            let mut reader = transfer.open().await?.into_pipe_reader()?;
            let first_byte = timeout_at(deadline, reader.read_u8()).await??;
            // Leave the pipe unread across this RPC and the cancel. The fixture
            // sends a body chunk larger than the pipe can hold.
            let status = timeout_at(deadline, client.status_get()).await??;
            transfer.cancel().await?;
            match transfer.ended().await {
                Err(TransferError::Cancelled(_)) => (),
                Err(error) => return Err(error.into()),
                Ok(_) => return Err("download completed before cancellation".into()),
            }
            json!({"first_byte": first_byte, "registered": status["registered"], "ended": "cancelled"})
        }
        _ => return Err(USAGE.into()),
    };
    println!("{result}");
    conn.close().await;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
