//! Route an image through the VM when it exceeds the inline image limit.

use serde_json::{json, Value};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::{timeout_at, Instant};
use unicode_general_category::get_general_category;

use crate::chat;
use crate::client::ReservedTransfer;
use crate::{
    ChatError, ChatSendError, Client, Error, MediaDestination, OutputModality, TransferError,
    TransferOpenParams, TransferReceipt,
};

impl Client {
    pub(crate) async fn route_image_upload<R: AsyncRead + Unpin>(
        &self,
        params: TransferOpenParams,
        source: &mut R,
        deadline: Instant,
    ) -> Result<TransferReceipt, TransferError> {
        self.require_grant("chat.image")?;
        let (reference, receipt) = if let Some(bytes) = params.expected_bytes() {
            let reference = ImageOptions::parse(&params)?.reference(self)?;
            let vm = TransferOpenParams::vm_upload(&reference.path, Some(bytes));
            let reservation = self.reserve_transfer(vm, deadline)?;
            let receipt = reference.upload(reservation, source).await?;
            (reference, receipt)
        } else {
            let limit = params.byte_limit();
            let mut reservation = self.reserve_transfer(params, deadline)?;
            let options = ImageOptions::parse(&reservation.params)?;
            // Hold the slot while the lookahead exists, even if the broker
            // delivers a terminal receipt before the caller polls us again.
            let _slot = reservation.slot();
            let mut prefix = Vec::with_capacity(limit as usize + 1);
            let mut probe = (&mut *source).take(limit + 1);
            tokio::select! {
                biased;
                error = self.wait_disconnected() => return Err(TransferError::NotDispatched(error)),
                read = timeout_at(deadline, probe.read_to_end(&mut prefix)) => {
                    read.map_err(|_| TransferError::NotDispatched(Error::Timeout))?
                        .map_err(|e| TransferError::Local(Error::pipe_io(e)))?;
                }
            }
            if prefix.len() as u64 <= limit {
                return reservation.upload(&mut prefix.as_slice()).await;
            }
            let reference = options.reference(self)?;
            reservation.retarget(TransferOpenParams::vm_upload(&reference.path, None))?;
            let receipt = reference
                .upload(reservation, &mut prefix.as_slice().chain(source))
                .await?;
            (reference, receipt)
        };

        reference.send(self, receipt.bytes, deadline).await
    }
}

struct ImageReference {
    path: String,
    message: Value,
}

struct ImageOptions<'a> {
    session: Option<&'a str>,
    text: &'a str,
    extension: &'static str,
    filename: Option<&'a str>,
    modality: Option<OutputModality>,
}

const MAX_TEXT_BYTES: usize = 64 * 1024;

impl<'a> ImageOptions<'a> {
    fn parse(params: &'a TransferOpenParams) -> Result<Self, TransferError> {
        let (session, text, mime, name, modality) = match params {
            TransferOpenParams::ChatImage {
                session_id,
                text,
                mime,
                ..
            } => (Some(session_id), text, mime, None, None),
            TransferOpenParams::ChatImageWithOptions {
                destination,
                text,
                mime,
                filename,
                output_modality,
                ..
            } => {
                let session = match destination {
                    MediaDestination::Main => None,
                    MediaDestination::SideChat(id) => Some(id),
                };
                (session, text, mime, filename.as_deref(), *output_modality)
            }
            _ => unreachable!("image routing requires an image operation"),
        };
        if let Some(id) = session {
            chat::check_session(id).map_err(TransferError::NotDispatched)?;
        }
        let ext = match mime.as_str() {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/gif" => "gif",
            "image/webp" => "webp",
            _ => {
                return Err(TransferError::NotDispatched(Error::Usage(
                    "unsupported image MIME type",
                )))
            }
        };
        if text.len() > MAX_TEXT_BYTES {
            return Err(TransferError::NotDispatched(Error::Usage(
                "image prompt exceeds 64 KiB",
            )));
        }
        if let Some(name) = name {
            // The broker uses Python str.isprintable(): separators and Other
            // characters are excluded, with an exception for ASCII space.
            if name.is_empty()
                || name.chars().count() > 255
                || name.chars().any(|c| {
                    c != ' '
                        && get_general_category(c)
                            .abbreviation()
                            .starts_with(['Z', 'C'])
                })
            {
                return Err(TransferError::NotDispatched(Error::Usage(
                    "invalid image filename",
                )));
            }
        }
        Ok(Self {
            session: session.map(String::as_str),
            text,
            extension: ext,
            filename: name,
            modality,
        })
    }

    fn reference(&self, client: &Client) -> Result<ImageReference, TransferError> {
        client.require_grant("chat.send_text")?;
        let folder = self.session.unwrap_or("main");
        let path = format!("amused/{folder}/{}.{}", uuid_v4()?, self.extension);
        let mut message_text = format!("This message references the image at VM path `{path}`.");
        if let Some(name) = self.filename {
            message_text.push_str("\nOriginal filename: ");
            message_text.push_str(name);
        }
        if message_text.len() + 2 + self.text.len() > MAX_TEXT_BYTES {
            return Err(TransferError::NotDispatched(Error::Usage(
                "image reference and prompt exceed 64 KiB",
            )));
        }
        message_text.push_str("\n\n");
        message_text.push_str(self.text);
        let mut message = match self.session {
            Some(id) => json!({"session_id": id}),
            None => json!({"main": true}),
        };
        message["text"] = Value::String(message_text);
        if let Some(modality) = self.modality {
            message["output_modality"] = json!(modality);
        }
        Ok(ImageReference { path, message })
    }
}

impl ImageReference {
    async fn upload<R: AsyncRead + Unpin>(
        &self,
        reservation: ReservedTransfer,
        source: &mut R,
    ) -> Result<TransferReceipt, TransferError> {
        let receipt = reservation.upload(source).await.map_err(|e| match e {
            TransferError::OutcomeUnknown(reason) => {
                TransferError::OutcomeUnknown(format!("VM upload to {}: {reason}", self.path))
            }
            other => other,
        })?;
        if receipt.result["vm_path"].as_str() != Some(&self.path) {
            return Err(TransferError::OutcomeUnknown(format!(
                "VM upload did not confirm {}",
                self.path
            )));
        }
        Ok(receipt)
    }

    async fn send(
        self,
        client: &Client,
        bytes: u64,
        deadline: Instant,
    ) -> Result<TransferReceipt, TransferError> {
        let result = async {
            let mut ack = client
                .send_text_rpc_until(&self.message, deadline, None)
                .await?;
            let session = self.message["session_id"].as_str();
            if ack["message_id"].as_str().is_none_or(str::is_empty)
                || session.is_some_and(|id| ack["session_id"] != id || ack["is_thread"] != true)
                || (session.is_none() && ack["is_thread"] == true)
            {
                return Err(ChatSendError::OutcomeUnknown(ChatError::InvalidResponse(
                    "invalid image reference acknowledgement",
                )));
            }
            ack["vm_path"] = json!(self.path);
            Ok(TransferReceipt { bytes, result: ack })
        }
        .await;
        result.map_err(|source| TransferError::ImageMessage {
            vm_path: self.path,
            source,
        })
    }
}

fn uuid_v4() -> Result<String, TransferError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| TransferError::Local(Error::pipe_io(io::Error::other(e.to_string()))))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}
