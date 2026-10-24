use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::proto;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("invalid payload: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("scheduler RPC failed: {0}")]
    Rpc(#[from] tonic::Status),
    #[error("task failed: {0}")]
    TaskFailed(Box<TaskFailure>),
    #[error("non-deterministic orchestration: {0}")]
    NonDeterminism(String),
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    #[error("invalid scheduler protocol: {0}")]
    Protocol(String),
    #[error("worker failed: {0}")]
    Worker(String),
    #[error("authentication failed: {0}")]
    Authentication(String),
    #[error("operation timed out")]
    Timeout,
    #[error("operation was canceled")]
    Canceled,
}

fn source_chain<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(Some(error), |error| error.source())
}

pub(crate) fn rpc_timed_out(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::DeadlineExceeded
        || source_chain(status).any(|error| error.is::<tonic::TimeoutExpired>())
}

pub(crate) fn rpc_is_transient(status: &tonic::Status) -> bool {
    rpc_timed_out(status)
        || matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::Aborted
        )
        || source_chain(status).any(|error| {
            error
                .downcast_ref::<std::io::Error>()
                .or_else(|| {
                    error
                        .downcast_ref::<h2::Error>()
                        .and_then(h2::Error::get_io)
                })
                .is_some_and(|error| {
                    matches!(
                        error.kind(),
                        std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::NotConnected
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::UnexpectedEof
                    )
                })
        })
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TaskFailure {
    pub error_type: String,
    pub message: String,
    pub stack_trace: Option<String>,
    pub inner: Option<Box<TaskFailure>>,
    pub non_retriable: bool,
    pub properties: BTreeMap<String, serde_json::Value>,
}

impl TaskFailure {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            stack_trace: None,
            inner: None,
            non_retriable: false,
            properties: BTreeMap::new(),
        }
    }

    pub fn non_retriable(mut self) -> Self {
        self.non_retriable = true;
        self
    }

    pub(crate) fn from_proto(value: proto::TaskFailureDetails) -> Result<Self> {
        Ok(Self {
            error_type: value.error_type,
            message: value.error_message,
            stack_trace: value.stack_trace,
            inner: value
                .inner_failure
                .map(|inner| Self::from_proto(*inner).map(Box::new))
                .transpose()?,
            non_retriable: value.is_non_retriable,
            properties: value
                .properties
                .into_iter()
                .map(|(key, value)| Ok((key, decode_property(value)?)))
                .collect::<Result<_>>()?,
        })
    }

    pub(crate) fn into_proto(self) -> proto::TaskFailureDetails {
        proto::TaskFailureDetails {
            error_type: self.error_type,
            error_message: self.message,
            stack_trace: self.stack_trace,
            inner_failure: self.inner.map(|inner| Box::new(inner.into_proto())),
            is_non_retriable: self.non_retriable,
            properties: self
                .properties
                .into_iter()
                .map(|(key, value)| (key, encode_property(value)))
                .collect(),
        }
    }
}

impl std::fmt::Display for TaskFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.error_type, self.message)
    }
}

impl std::error::Error for TaskFailure {}

impl From<TaskFailure> for Error {
    fn from(failure: TaskFailure) -> Self {
        Self::TaskFailed(Box::new(failure))
    }
}

impl From<Error> for TaskFailure {
    fn from(error: Error) -> Self {
        match error {
            Error::TaskFailed(failure) => *failure,
            other => Self::new("durabletask.Error", other.to_string()).non_retriable(),
        }
    }
}

fn decode_property(value: prost_types::Value) -> Result<serde_json::Value> {
    use prost_types::value::Kind;
    Ok(match value.kind {
        Some(Kind::NullValue(_)) => serde_json::Value::Null,
        Some(Kind::BoolValue(value)) => serde_json::Value::Bool(value),
        Some(Kind::NumberValue(value)) => {
            let number = if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_991.0 {
                serde_json::Number::from(value as i64)
            } else {
                serde_json::Number::from_f64(value)
                    .ok_or_else(|| Error::Protocol("non-finite failure property".into()))?
            };
            serde_json::Value::Number(number)
        }
        Some(Kind::StringValue(value)) => serde_json::Value::String(value),
        Some(Kind::ListValue(value)) => serde_json::Value::Array(
            value
                .values
                .into_iter()
                .map(decode_property)
                .collect::<Result<_>>()?,
        ),
        Some(Kind::StructValue(value)) => serde_json::Value::Object(
            value
                .fields
                .into_iter()
                .map(|(key, value)| Ok((key, decode_property(value)?)))
                .collect::<Result<_>>()?,
        ),
        None => return Err(Error::Protocol("failure property has no value".into())),
    })
}

fn encode_property(value: serde_json::Value) -> prost_types::Value {
    use prost_types::value::Kind;
    let kind = match value {
        serde_json::Value::Null => Kind::NullValue(0),
        serde_json::Value::Bool(value) => Kind::BoolValue(value),
        serde_json::Value::Number(value) => Kind::NumberValue(
            value
                .as_f64()
                .expect("serde_json numbers have a finite f64 representation"),
        ),
        serde_json::Value::String(value) => Kind::StringValue(value),
        serde_json::Value::Array(values) => Kind::ListValue(prost_types::ListValue {
            values: values.into_iter().map(encode_property).collect(),
        }),
        serde_json::Value::Object(values) => Kind::StructValue(prost_types::Struct {
            fields: values
                .into_iter()
                .map(|(key, value)| (key, encode_property(value)))
                .collect(),
        }),
    };
    prost_types::Value { kind: Some(kind) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_failure_round_trips() {
        let mut failure = TaskFailure::new("Example", "failure").non_retriable();
        failure.stack_trace = Some("test trace".into());
        failure.inner = Some(Box::new(TaskFailure::new("Inner", "cause")));
        failure.properties.insert(
            "details".into(),
            serde_json::json!({
                "text": "value", "number": 4.5, "bool": true, "list": [null, "item"]
            }),
        );
        assert_eq!(
            TaskFailure::from_proto(failure.clone().into_proto()).unwrap(),
            failure
        );
    }

    #[test]
    fn malformed_failure_properties_fail_explicitly() {
        for value in [
            prost_types::Value { kind: None },
            prost_types::Value {
                kind: Some(prost_types::value::Kind::NumberValue(f64::NAN)),
            },
        ] {
            assert!(decode_property(value).is_err());
        }
    }

    #[test]
    fn remote_failure_survives_error_conversion() {
        let failure = TaskFailure::new("RemoteError", "message");
        assert_eq!(TaskFailure::from(Error::from(failure.clone())), failure);
    }
}
