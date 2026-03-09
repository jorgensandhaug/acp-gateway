use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcId {
    Number(i64),
    String(String),
    Null,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<JsonRpcId>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: JsonRpcId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredTerminalResponse {
    pub is_error: bool,
    pub payload: Value,
}

#[derive(Debug, Clone, Default)]
pub struct OpenClawMeta {
    pub client_id: Option<String>,
    pub request_id: Option<String>,
    pub draft_revision: Option<String>,
    pub transport: Option<String>,
    pub session_id: Option<String>,
    pub session_key: Option<String>,
}

pub fn parse_request_line(line: &str) -> Result<JsonRpcRequest> {
    let value: Value = serde_json::from_str(line)?;
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("JSON-RPC payload must be an object"))?;
    if object.get("method").is_none() {
        return Err(anyhow!("JSON-RPC request is missing method"));
    }
    let request = serde_json::from_value::<JsonRpcRequest>(Value::Object(object.clone()))?;
    if request.jsonrpc != "2.0" {
        return Err(anyhow!("unsupported jsonrpc version"));
    }
    Ok(request)
}

pub fn parse_openclaw_meta(params: &Value) -> OpenClawMeta {
    let meta = params
        .get("_meta")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    OpenClawMeta {
        client_id: meta
            .get("openclawClientId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        request_id: meta
            .get("openclawRequestId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        draft_revision: meta
            .get("openclawDraftRevision")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        transport: meta
            .get("openclawTransport")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        session_id: meta
            .get("openclawSessionId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        session_key: meta
            .get("openclawSessionKey")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
    }
}

pub fn response_line(id: JsonRpcId, result: Value) -> Result<String> {
    response_line_with_meta(id, result, None)
}

pub fn response_line_with_meta(id: JsonRpcId, result: Value, meta: Option<Value>) -> Result<String> {
    let mut object = Map::new();
    object.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
    object.insert("id".to_string(), serde_json::to_value(id)?);
    let result = if let Some(meta) = meta {
        match result {
            Value::Object(mut inner) => {
                inner.insert("_meta".to_string(), meta);
                Value::Object(inner)
            }
            other => other,
        }
    } else {
        result
    };
    object.insert("result".to_string(), result);
    Ok(serde_json::to_string(&Value::Object(object))?)
}

pub fn error_line(id: JsonRpcId, code: i64, message: impl Into<String>, data: Option<Value>) -> Result<String> {
    Ok(serde_json::to_string(&JsonRpcResponse {
        jsonrpc: "2.0".to_string(),
        id,
        result: None,
        error: Some(JsonRpcError {
            code,
            message: message.into(),
            data,
        }),
    })?)
}

pub fn notification_line(method: &str, params: Value) -> Result<String> {
    Ok(serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    }))?)
}

impl StoredTerminalResponse {
    pub fn from_result(result: Value) -> Self {
        Self {
            is_error: false,
            payload: result,
        }
    }

    pub fn from_error(code: i64, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            is_error: true,
            payload: serde_json::to_value(JsonRpcError {
                code,
                message: message.into(),
                data,
            })
            .expect("JsonRpcError serializes"),
        }
    }

    pub fn to_line(&self, id: JsonRpcId) -> Result<String> {
        if self.is_error {
            let error: JsonRpcError = serde_json::from_value(self.payload.clone())?;
            Ok(serde_json::to_string(&JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id,
                result: None,
                error: Some(error),
            })?)
        } else {
            response_line(id, self.payload.clone())
        }
    }
}
