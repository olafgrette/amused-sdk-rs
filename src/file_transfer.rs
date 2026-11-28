//! Finite, receipt-checked transfers between an async source or a local file and the broker.

use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tempfile::{NamedTempFile, TempPath};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::{oneshot, OwnedSemaphorePermit};
use tokio::time::{timeout_at, Instant};

use crate::client::ReservedTransfer;
use crate::transfer::{ManagedTransfer, TransferError, TransferReceipt};
use crate::{Client, Error, PipeDirection, PipeReader, TransferOpenParams};

const CHUNK_BYTES: usize = 32 * 1024;

impl Client {
    /// Upload a source and return its receipt. Chat images above the inline limit
    /// are uploaded to the VM and referenced in a message to the original destination.
    /// Its acknowledgement includes `vm_path`. Both steps share the original deadline.
    /// Enforce the operation limit while reading. Confirm the source only after EOF,
    /// length validation, and writer closure.
    /// A lost receipt can leave the remote outcome unknown.
    pub async fn upload_from<R: AsyncRead + Unpin>(
        &self,
        params: TransferOpenParams,
        source: &mut R,
        timeout: Duration,
    ) -> Result<TransferReceipt, TransferError> {
        let deadline = transfer_deadline(&params, PipeDirection::Write, timeout)?;
        if matches!(
            params,
            TransferOpenParams::ChatImage { .. } | TransferOpenParams::ChatImageWithOptions { .. }
        ) && params
            .expected_bytes()
            .is_none_or(|bytes| bytes > params.byte_limit())
        {
            return self.route_image_upload(params, source, deadline).await;
        }
        self.reserve_transfer(params, deadline)?
            .upload(source)
            .await
    }
}

impl ReservedTransfer {
    pub(crate) async fn upload<R: AsyncRead + Unpin>(
        self,
        source: &mut R,
    ) -> Result<TransferReceipt, TransferError> {
        let expected = self.params.expected_bytes();
        let limit = expected.unwrap_or_else(|| self.params.byte_limit());
        let mut transfer = self.begin().await?;
        let opened = transfer.open().await?;
        let copy = async {
            // Owning the writer in this future closes it before source_done or cancel.
            let mut writer = opened.into_pipe_writer().map_err(TransferError::Local)?;
            let mut bytes = 0;
            let mut buffer = vec![0; CHUNK_BYTES];
            loop {
                let n = read_chunk(source, &mut buffer, &mut bytes, limit).await?;
                if n == 0 {
                    break;
                }
                writer.write_all(&buffer[..n]).await.map_err(local_io)?;
            }
            check_length(bytes, expected)?;
            Ok(bytes)
        };
        let copied = tokio::select! {
            biased;
            terminal = transfer.ended() => {
                terminal?;
                return Err(TransferError::OutcomeUnknown(
                    "broker reported upload completion before source confirmation".into(),
                ));
            }
            copied = copy => copied,
        };
        let bytes = match copied {
            Ok(bytes) => bytes,
            Err(error) => return Err(cancel_upload(&mut transfer, error).await),
        };
        if let Err(error) = transfer.source_done(bytes).await {
            return Err(cancel_upload(&mut transfer, error).await);
        }
        let receipt = transfer.ended().await?;
        if receipt.bytes != bytes {
            return Err(TransferError::OutcomeUnknown(format!(
                "broker reported {} bytes after uploading {bytes}",
                receipt.bytes
            )));
        }
        Ok(receipt)
    }
}

impl Client {
    /// Reserve a transfer slot and drain a download into private staging beside
    /// `destination`. Publish a new file after EOF, a matching success receipt,
    /// and successful local flush and sync.
    /// An existing destination, including a dangling symlink, takes precedence.
    /// Once submitted, the final no-replace filesystem operation runs to completion.
    pub async fn download_to_path(
        &self,
        params: TransferOpenParams,
        destination: &Path,
        timeout: Duration,
    ) -> Result<TransferReceipt, TransferError> {
        let deadline = transfer_deadline(&params, PipeDirection::Read, timeout)?;
        let expected = params.expected_bytes();
        let limit = expected.unwrap_or_else(|| params.byte_limit());
        let reservation = self.reserve_transfer(params, deadline)?;
        let target = destination.to_owned();
        // The blocking task can outlive its caller. Carry its quota slot into the
        // task and back with the file, including while the caller is not polled.
        let stage = tokio::task::spawn_blocking(move || {
            if Instant::now() >= deadline {
                return Err(TransferError::NotDispatched(Error::Timeout));
            }
            let (destination, file) = staging_file(target).map_err(local_io)?;
            Ok((destination, file, reservation))
        });
        let (destination, staged, reservation) = timeout_at(deadline, stage)
            .await
            .map_err(|_| TransferError::NotDispatched(Error::Timeout))?
            .map_err(|error| local_io(io::Error::other(error)))??;
        // An unpolled caller still owns the staging name after a worker has
        // finished (including with an error). Charge both name and disk work.
        let slot = reservation.slot();
        let (file, path) = staged.into_parts();
        let sink = StagedSink {
            file,
            _slot: slot.clone(),
        };
        let mut transfer = reservation.begin().await?;
        let reader = transfer
            .open()
            .await?
            .into_pipe_reader()
            .map_err(TransferError::Local)?;
        let finish = async {
            // Core can finish while bytes are still buffered in the pipe. Conversely,
            // a short EOF can precede the upstream refusal that explains it.
            let (receipt, (bytes, sink)) =
                tokio::try_join!(biased; transfer.ended(), sink.drain(reader, limit))?;
            check_length(bytes, expected)?;
            check_length(bytes, Some(receipt.bytes))?;
            Ok((receipt, sink))
        };
        let (receipt, sink) = timeout_at(deadline, finish)
            .await
            .map_err(|_| TransferError::Interrupted(Error::Timeout))??;
        publish(path, destination, sink, receipt.bytes, deadline).await?;
        Ok(receipt)
    }
}

fn transfer_deadline(
    params: &TransferOpenParams,
    direction: PipeDirection,
    timeout: Duration,
) -> Result<Instant, TransferError> {
    if params.expected_direction() != direction {
        return Err(TransferError::Local(Error::Usage(
            "wrong direction for transfer helper",
        )));
    }
    if timeout.is_zero() {
        return Err(TransferError::NotDispatched(Error::Timeout));
    }
    Instant::now()
        .checked_add(timeout)
        .ok_or(TransferError::Local(Error::Usage(
            "transfer timeout is too large",
        )))
}

fn staging_file(destination: PathBuf) -> io::Result<(PathBuf, NamedTempFile)> {
    // Resolve a relative destination once, across any intervening change of cwd.
    let destination = if destination.is_absolute() {
        destination
    } else {
        std::env::current_dir()?.join(destination)
    };
    match destination.symlink_metadata() {
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                destination.display().to_string(),
            ))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    let parent = destination.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "destination has no parent directory",
        )
    })?;
    let file = NamedTempFile::new_in(parent)?;
    Ok((destination, file))
}

// Keep the local file and its quota slot together even if cancellation detaches
// an in-flight disk syscall after the broker has already delivered its receipt.
struct StagedSink {
    file: File,
    _slot: Arc<OwnedSemaphorePermit>,
}

impl StagedSink {
    async fn drain(
        mut self,
        mut reader: PipeReader,
        limit: u64,
    ) -> Result<(u64, Self), TransferError> {
        let mut buffer = vec![0; CHUNK_BYTES];
        let mut bytes = 0;
        loop {
            let n = read_chunk(&mut reader, &mut buffer, &mut bytes, limit).await?;
            if n == 0 {
                return Ok((bytes, self));
            }
            (self, buffer) = tokio::task::spawn_blocking(move || {
                self.file.write_all(&buffer[..n])?;
                Ok::<_, io::Error>((self, buffer))
            })
            .await
            .map_err(|error| local_io(io::Error::other(error)))?
            .map_err(local_io)?;
        }
    }
}

async fn publish(
    path: TempPath,
    destination: PathBuf,
    sink: StagedSink,
    bytes: u64,
    deadline: Instant,
) -> Result<(), TransferError> {
    // Keep staging in the caller while the blocking pool is busy. Handing the
    // path to a ready worker commits the operation. From then on, observe the
    // filesystem result even if the syscall itself takes us past the deadline.
    let (ready, available) = oneshot::channel();
    let (commit, staged) = std::sync::mpsc::sync_channel::<TempPath>(1);
    let worker = tokio::task::spawn_blocking(move || {
        let StagedSink { mut file, _slot } = sink;
        file.flush().map_err(local_io)?;
        file.sync_all().map_err(local_io)?;
        check_length(file.metadata().map_err(local_io)?.len(), Some(bytes))?;
        drop(file);
        if ready.send(()).is_ok() {
            // The caller may stop polling after we signal readiness. Bound the
            // time a ready worker can occupy the blocking pool in that case.
            let remaining = deadline.saturating_duration_since(Instant::now());
            let path = match staged.recv_timeout(remaining) {
                Ok(path) => path,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    return Err(TransferError::Interrupted(Error::Timeout));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
            };
            if Instant::now() >= deadline {
                return Err(TransferError::Interrupted(Error::Timeout));
            }
            path.persist_noclobber(destination)
                .map_err(|error| local_io(error.error))?;
        }
        Ok(())
    });
    // A closed channel means the worker exited. The join reports its failure.
    if timeout_at(deadline, available)
        .await
        .map_err(|_| TransferError::Interrupted(Error::Timeout))?
        .is_ok()
    {
        let _ = commit.send(path);
    }
    worker
        .await
        .map_err(|error| local_io(io::Error::other(error)))?
}

async fn read_chunk(
    source: &mut (impl AsyncRead + Unpin),
    buffer: &mut [u8],
    bytes: &mut u64,
    limit: u64,
) -> Result<usize, TransferError> {
    let n = source.read(buffer).await.map_err(local_io)?;
    *bytes += n as u64;
    if *bytes > limit {
        return Err(local_io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("transfer exceeds its {limit}-byte limit"),
        )));
    }
    Ok(n)
}

fn local_io(error: io::Error) -> TransferError {
    TransferError::Local(Error::pipe_io(error))
}

fn check_length(actual: u64, expected: Option<u64>) -> Result<(), TransferError> {
    if let Some(expected) = expected {
        if expected != actual {
            return Err(local_io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("transfer length {actual} differs from expected {expected}"),
            )));
        }
    }
    Ok(())
}

async fn cancel_upload(transfer: &mut ManagedTransfer, local: TransferError) -> TransferError {
    // EPIPE can precede a refusal or an unknown-outcome decision on the control
    // socket. A cancellation request alone says nothing about remote commitment.
    let _ = transfer.cancel().await;
    match transfer.ended().await {
        Err(TransferError::Cancelled(_) | TransferError::Interrupted(_))
            if matches!(local, TransferError::Local(_)) =>
        {
            local
        }
        Err(terminal) => terminal,
        Ok(_) => TransferError::OutcomeUnknown(format!(
            "broker reported completion after upload failed: {local}"
        )),
    }
}
