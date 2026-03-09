use acp_shared::{error_line, JsonRpcId};
use anyhow::Error as AnyhowError;
use serde_json::{json, Value};
use std::{error::Error, fmt};

#[derive(Debug)]
pub(crate) enum GatewayError {
    InvalidParams(String),
    SessionNotFound(String),
    SessionClosed(String),
    LeaseConflict {
        session_id: String,
        owner_client_id: String,
        attempted_client_id: String,
    },
    ActiveTurnConflict {
        session_id: String,
        request_id: String,
    },
    RequestConflict {
        request_id: String,
        session_id: String,
    },
    InvalidMode(String),
    Internal(AnyhowError),
}

impl GatewayError {
    pub(crate) fn to_jsonrpc_line(&self, id: Option<JsonRpcId>) -> String {
        error_line(id.unwrap_or(JsonRpcId::Null), self.code(), self.message(), self.data())
            .unwrap_or_else(|_| {
                "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":\"failed to serialize error\"}}".to_string()
            })
    }

    pub(crate) fn code(&self) -> i64 {
        match self {
            GatewayError::InvalidParams(_) => -32602,
            GatewayError::SessionNotFound(_) => -32004,
            GatewayError::SessionClosed(_) => -32005,
            GatewayError::LeaseConflict { .. } => -32009,
            GatewayError::ActiveTurnConflict { .. } => -32010,
            GatewayError::RequestConflict { .. } => -32011,
            GatewayError::InvalidMode(_) => -32012,
            GatewayError::Internal(_) => -32603,
        }
    }

    pub(crate) fn message(&self) -> String {
        match self {
            GatewayError::InvalidParams(message) => message.clone(),
            GatewayError::SessionNotFound(session_id) => {
                format!("session {session_id} was not found")
            }
            GatewayError::SessionClosed(session_id) => format!("session {session_id} is closed"),
            GatewayError::LeaseConflict { session_id, .. } => {
                format!("writer lease for session {session_id} is held by another client")
            }
            GatewayError::ActiveTurnConflict { session_id, .. } => {
                format!("session {session_id} already has an active turn")
            }
            GatewayError::RequestConflict { request_id, .. } => {
                format!("request {request_id} is already bound to another session")
            }
            GatewayError::InvalidMode(mode) => format!("unsupported mode {mode}"),
            GatewayError::Internal(error) => error.to_string(),
        }
    }

    pub(crate) fn data(&self) -> Option<Value> {
        match self {
            GatewayError::LeaseConflict {
                session_id,
                owner_client_id,
                attempted_client_id,
            } => Some(json!({
                "sessionId": session_id,
                "ownerClientId": owner_client_id,
                "attemptedClientId": attempted_client_id,
            })),
            GatewayError::ActiveTurnConflict {
                session_id,
                request_id,
            } => Some(json!({
                "sessionId": session_id,
                "requestId": request_id,
            })),
            GatewayError::RequestConflict {
                request_id,
                session_id,
            } => Some(json!({
                "requestId": request_id,
                "sessionId": session_id,
            })),
            GatewayError::Internal(_) => None,
            _ => None,
        }
    }
}

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl Error for GatewayError {}

impl From<AnyhowError> for GatewayError {
    fn from(value: AnyhowError) -> Self {
        GatewayError::Internal(value)
    }
}

impl From<rusqlite::Error> for GatewayError {
    fn from(value: rusqlite::Error) -> Self {
        GatewayError::Internal(value.into())
    }
}

impl From<serde_json::Error> for GatewayError {
    fn from(value: serde_json::Error) -> Self {
        GatewayError::Internal(value.into())
    }
}
