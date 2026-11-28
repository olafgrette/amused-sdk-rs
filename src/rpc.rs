//! JSON-RPC 2.0 wire types and AMuseD Phase 2 protocol messages.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::error::{Error, RpcError, WireError};
use crate::wire::PipeDirection;

/// Current local protocol version.
pub const PROTOCOL_VERSION: u32 = 1;

/// Peer role requested during `hello`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Client,
    Provider,
}

/// Parsed `hello` response payload.
#[derive(Debug, Clone, PartialEq)]
pub struct HelloResult {
    pub version: u32,
    pub role: Option<Role>,
    /// Operations explicitly granted to this Unix peer by the broker.
    pub operations: BTreeSet<String>,
    /// Command namespaces granted at handshake. Older brokers omit this field.
    pub namespaces: BTreeSet<String>,
    pub raw: Value,
}

impl HelloResult {
    pub fn from_value(value: Value) -> Result<Self, Error> {
        let obj = value
            .as_object()
            .ok_or_else(|| WireError::MalformedJsonRpc("hello result must be an object".into()))?;
        let version = match obj.get("version") {
            Some(v) => {
                let raw_v = v.as_u64().ok_or_else(|| {
                    WireError::MalformedJsonRpc("hello result version must be an integer".into())
                })?;
                if raw_v != u64::from(PROTOCOL_VERSION) {
                    return Err(Error::UnsupportedVersion {
                        expected: PROTOCOL_VERSION,
                        actual: raw_v,
                    });
                }
                PROTOCOL_VERSION
            }
            None => return Err(WireError::MalformedJsonRpc("missing hello version".into()).into()),
        };
        let role = obj
            .get("role")
            .ok_or_else(|| WireError::MalformedJsonRpc("missing hello role".into()))?;
        let role = serde_json::from_value::<Role>(role.clone())
            .map_err(|_| WireError::MalformedJsonRpc("invalid hello role".into()))?;
        let grants = obj
            .get("grants")
            .and_then(Value::as_object)
            .ok_or_else(|| WireError::MalformedJsonRpc("hello grants must be an object".into()))?;
        let operations = grant_names(grants.get("operations"), "operations")?;
        let namespaces = match grants.get("namespaces") {
            Some(names) => grant_names(Some(names), "namespaces")?,
            None => BTreeSet::new(),
        };
        Ok(Self {
            version,
            role: Some(role),
            operations,
            namespaces,
            raw: value,
        })
    }
}

fn grant_names(value: Option<&Value>, field: &str) -> Result<BTreeSet<String>, WireError> {
    let names = value.and_then(Value::as_array).ok_or_else(|| {
        WireError::MalformedJsonRpc(format!("hello grants.{field} must be an array"))
    })?;
    names
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    WireError::MalformedJsonRpc(format!("invalid name in grants.{field}"))
                })
        })
        .collect()
}

/// Command parameter schema for `provider.describe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParamSpec {
    #[serde(rename = "type")]
    pub param_type: String,
    pub description: String,
}

impl ParamSpec {
    pub fn new(param_type: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            param_type: param_type.into(),
            description: description.into(),
        }
    }
}

/// One command entry returned in `provider.describe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub description: String,
    #[serde(default)]
    pub required: BTreeMap<String, ParamSpec>,
    #[serde(default)]
    pub optional: BTreeMap<String, ParamSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl CommandSpec {
    pub fn new(description: impl Into<String>) -> Self {
        Self {
            description: description.into(),
            required: BTreeMap::new(),
            optional: BTreeMap::new(),
            timeout_ms: None,
        }
    }
}

/// Complete command catalog returned by `provider.describe`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderDescription {
    pub commands: BTreeMap<String, CommandSpec>,
}

/// Incoming `provider.invoke` request parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct InvokeRequest {
    pub command: String,
    pub args: Value,
    pub timeout_ms: Option<u64>,
    pub raw: Value,
}

impl InvokeRequest {
    pub fn from_params(params: Value) -> Result<Self, RpcError> {
        let obj = params
            .as_object()
            .ok_or_else(|| RpcError::new(-32602, "provider.invoke params must be an object"))?;
        let command = obj
            .get("command")
            .and_then(Value::as_str)
            .filter(|command| !command.is_empty())
            .ok_or_else(|| RpcError::new(-32602, "provider.invoke requires string 'command'"))?
            .to_owned();
        let args = obj
            .get("args")
            .filter(|args| args.is_object())
            .cloned()
            .ok_or_else(|| RpcError::new(-32602, "provider.invoke requires object 'args'"))?;
        let timeout_ms = obj
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .filter(|timeout| *timeout > 0)
            .ok_or_else(|| {
                RpcError::new(
                    -32602,
                    "provider.invoke requires positive integer 'timeout_ms'",
                )
            })?;
        Ok(Self {
            command,
            args,
            timeout_ms: Some(timeout_ms),
            raw: params,
        })
    }
}

/// Unsolicited JSON-RPC 2.0 notification from the peer.
#[derive(Debug, Clone, PartialEq)]
pub struct Notification {
    pub method: String,
    pub params: Value,
}

/// Parameters for a `transfer.open` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferOpenParams {
    VmDownload {
        vm_path: String,
        expected_bytes: Option<u64>,
    },
    VmUpload {
        vm_path: String,
        expected_bytes: Option<u64>,
    },
    ChatImage {
        session_id: String,
        text: String,
        mime: String,
        expected_bytes: Option<u64>,
    },
}

impl TransferOpenParams {
    pub fn operation(&self) -> &'static str {
        match self {
            Self::VmDownload { .. } => "vm.download",
            Self::VmUpload { .. } => "vm.upload",
            Self::ChatImage { .. } => "chat.image",
        }
    }
    pub fn vm_download(vm_path: impl Into<String>, expected_bytes: Option<u64>) -> Self {
        Self::VmDownload {
            vm_path: vm_path.into(),
            expected_bytes,
        }
    }

    pub fn vm_upload(vm_path: impl Into<String>, expected_bytes: Option<u64>) -> Self {
        Self::VmUpload {
            vm_path: vm_path.into(),
            expected_bytes,
        }
    }

    pub fn chat_image(
        session_id: impl Into<String>,
        text: impl Into<String>,
        mime: impl Into<String>,
        expected_bytes: Option<u64>,
    ) -> Self {
        Self::ChatImage {
            session_id: session_id.into(),
            text: text.into(),
            mime: mime.into(),
            expected_bytes,
        }
    }

    pub fn expected_direction(&self) -> PipeDirection {
        match self {
            Self::VmDownload { .. } => PipeDirection::Read,
            Self::VmUpload { .. } | Self::ChatImage { .. } => PipeDirection::Write,
        }
    }

    pub fn to_json_params(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("op".into(), Value::from(self.operation()));
        match self {
            Self::VmDownload {
                vm_path,
                expected_bytes,
            } => {
                obj.insert("source".into(), json!({ "vm_path": vm_path }));
                if let Some(n) = expected_bytes {
                    obj.insert("expected_bytes".into(), Value::from(*n));
                }
            }
            Self::VmUpload {
                vm_path,
                expected_bytes,
            } => {
                obj.insert("vm_path".into(), Value::String(vm_path.clone()));
                if let Some(n) = expected_bytes {
                    obj.insert("expected_bytes".into(), Value::from(*n));
                }
            }
            Self::ChatImage {
                session_id,
                text,
                mime,
                expected_bytes,
            } => {
                obj.insert("session_id".into(), Value::String(session_id.clone()));
                obj.insert("text".into(), Value::String(text.clone()));
                obj.insert("mime".into(), Value::String(mime.clone()));
                if let Some(n) = expected_bytes {
                    obj.insert("expected_bytes".into(), Value::from(*n));
                }
            }
        }
        Value::Object(obj)
    }
}

/// Validated metadata inside a `transfer.open` success response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferOpenResult {
    pub transfer: String,
    pub fd: PipeDirection,
}

impl TransferOpenResult {
    pub fn from_value(value: &Value) -> Result<Self, WireError> {
        let obj = value.as_object().ok_or_else(|| {
            WireError::TransferMetadataMismatch("transfer.open result must be an object".into())
        })?;
        let transfer = obj
            .get("transfer")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                WireError::TransferMetadataMismatch("missing string 'transfer' field".into())
            })?
            .to_owned();
        let fd_str = obj.get("fd").and_then(Value::as_str).ok_or_else(|| {
            WireError::TransferMetadataMismatch("missing string 'fd' field".into())
        })?;
        let fd = PipeDirection::parse(fd_str).ok_or_else(|| {
            WireError::TransferMetadataMismatch(format!("invalid 'fd' direction: {fd_str}"))
        })?;
        Ok(Self { transfer, fd })
    }
}

/// Parse an Appendix D prefixed request ID (`p<u64>` or `c<u64>`, positive, no leading zeroes).
pub fn parse_prefixed_id(id: &str, prefix: char) -> Option<u64> {
    let rest = id.strip_prefix(prefix)?;
    if rest.is_empty() || rest.starts_with('0') || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num: u64 = rest.parse().ok()?;
    if num == 0 {
        return None;
    }
    Some(num)
}

/// Format an outgoing peer request ID (`p1`, `p2`, ...).
pub fn format_peer_id(seq: u64) -> String {
    debug_assert!(seq > 0);
    format!("p{seq}")
}

/// Decoded JSON-RPC 2.0 control message.
#[derive(Debug, Clone)]
pub enum JsonRpcMessage {
    Request {
        id: String,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    ResponseOk {
        id: String,
        result: Value,
    },
    ResponseErr {
        id: String,
        error: RpcError,
    },
}

impl JsonRpcMessage {
    pub fn from_value(value: Value) -> Result<Self, WireError> {
        let mut obj = match value {
            Value::Object(map) => map,
            _ => return Err(WireError::NotJsonObject),
        };
        match obj.get("jsonrpc").and_then(Value::as_str) {
            Some("2.0") => {}
            _ => {
                return Err(WireError::MalformedJsonRpc(
                    "missing or invalid jsonrpc version".into(),
                ));
            }
        }

        let has_method = obj.contains_key("method");
        let has_result = obj.contains_key("result");
        let has_error = obj.contains_key("error");

        if has_method {
            if has_result || has_error {
                return Err(WireError::MalformedJsonRpc(
                    "request/notification must not contain result or error".into(),
                ));
            }
            let method = match obj.remove("method") {
                Some(Value::String(m)) if !m.is_empty() => m,
                _ => {
                    return Err(WireError::MalformedJsonRpc(
                        "method must be a non-empty string".into(),
                    ));
                }
            };
            let params = match obj.remove("params") {
                None => Value::Object(Map::new()),
                Some(v @ Value::Object(_)) => v,
                Some(_) => {
                    return Err(WireError::MalformedJsonRpc(
                        "params must be a JSON object".into(),
                    ));
                }
            };
            match obj.remove("id") {
                None => Ok(Self::Notification { method, params }),
                Some(Value::String(id)) => Ok(Self::Request { id, method, params }),
                Some(_) => Err(WireError::MalformedJsonRpc(
                    "request id must be a string".into(),
                )),
            }
        } else {
            let id = match obj.remove("id") {
                Some(Value::String(id)) => id,
                _ => {
                    return Err(WireError::MalformedJsonRpc(
                        "response requires string id".into(),
                    ));
                }
            };
            if has_result == has_error {
                return Err(WireError::MalformedJsonRpc(
                    "response must contain exactly one of result or error".into(),
                ));
            }
            if has_result {
                let result = obj.remove("result").expect("checked contains_key");
                Ok(Self::ResponseOk { id, result })
            } else {
                let err_val = obj.remove("error").expect("checked contains_key");
                let error: RpcError = serde_json::from_value(err_val).map_err(|e| {
                    WireError::MalformedJsonRpc(format!("invalid error object: {e}"))
                })?;
                Ok(Self::ResponseErr { id, error })
            }
        }
    }

    pub fn request_value(id: &str, method: &str, params: Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
    }

    pub fn notification_value(method: &str, params: Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        })
    }

    pub fn response_ok_value(id: &str, result: Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        })
    }

    pub fn response_err_value(id: &str, error: &RpcError) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": error,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invoke_request_requires_command_args_and_positive_timeout() {
        let req = InvokeRequest::from_params(json!({
            "command": "test.echo",
            "args": {"marker": "m1"},
            "timeout_ms": 5000
        }))
        .unwrap();
        assert_eq!(req.command, "test.echo");
        assert_eq!(req.args, json!({"marker": "m1"}));
        assert_eq!(req.timeout_ms, Some(5000));

        for (params, message) in [
            (
                json!({"command": "test.echo", "params": {"marker": "m1"}, "remaining_ms": 5000}),
                "provider.invoke requires object 'args'",
            ),
            (
                json!({"args": {}, "timeout_ms": 5000}),
                "provider.invoke requires string 'command'",
            ),
            (
                json!({"command": "test.echo", "args": [], "timeout_ms": 5000}),
                "provider.invoke requires object 'args'",
            ),
            (
                json!({"command": "test.echo", "args": {}, "timeout_ms": 0}),
                "provider.invoke requires positive integer 'timeout_ms'",
            ),
            (
                json!({"command": "test.echo", "args": {}, "timeout_ms": 1.5}),
                "provider.invoke requires positive integer 'timeout_ms'",
            ),
            (
                json!({"command": "test.echo", "args": {}, "budget_ms": 5000}),
                "provider.invoke requires positive integer 'timeout_ms'",
            ),
        ] {
            let err = InvokeRequest::from_params(params).unwrap_err();
            assert_eq!(err.code, -32602);
            assert_eq!(err.message, message);
        }
    }
}
