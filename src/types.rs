use std::marker::PhantomData;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{Error, Result};

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self> {
                let value = value.into();
                validate_name(&value)?;
                Ok(Self(value))
            }
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl TryFrom<String> for $name {
            type Error = Error;
            fn try_from(value: String) -> Result<Self> {
                Self::new(value)
            }
        }
        impl From<$name> for String {
            fn from(value: $name) -> String {
                value.0
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

identifier!(InstanceId);
identifier!(ExecutionId);

/// W3C trace context included in scheduler requests and delivered work items.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceContext {
    pub trace_parent: String,
    pub trace_state: Option<String>,
}

impl TraceContext {
    pub(crate) fn validate(&self) -> Result<()> {
        let fields: Vec<_> = self.trace_parent.split('-').collect();
        let hex = |value: &str, length| {
            value.len() == length
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        if fields.len() != 4
            || fields[0] != "00"
            || !hex(fields[1], 32)
            || fields[1].bytes().all(|byte| byte == b'0')
            || !hex(fields[2], 16)
            || fields[2].bytes().all(|byte| byte == b'0')
            || !hex(fields[3], 2)
        {
            return Err(Error::InvalidArgument(
                "trace_parent must be a W3C version 00 traceparent with nonzero trace and span IDs"
                    .into(),
            ));
        }
        if self.trace_state.as_ref().is_some_and(|state| {
            state.len() > 512
                || !state.is_ascii()
                || state.bytes().any(|byte| byte.is_ascii_control())
        }) {
            return Err(Error::InvalidArgument(
                "trace_state must contain at most 512 printable ASCII bytes".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn into_proto(self) -> crate::proto::TraceContext {
        crate::proto::TraceContext {
            trace_parent: self.trace_parent,
            trace_state: self.trace_state,
            ..Default::default()
        }
    }
}

pub(crate) fn validate_name(value: &str) -> Result<()> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(Error::InvalidArgument(
            "names and IDs must be nonempty and contain no control characters".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct TaskKey {
    pub(crate) name: String,
    pub(crate) version: String,
}

impl TaskKey {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        validate_name(&name)?;
        Ok(Self {
            name,
            version: String::new(),
        })
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Result<Self> {
        let version = version.into();
        validate_name(&version)?;
        self.version = version;
        Ok(self)
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn version(&self) -> &str {
        &self.version
    }
}

macro_rules! task_reference {
    ($name:ident) => {
        #[derive(Debug)]
        pub struct $name<I, O> {
            pub(crate) key: TaskKey,
            marker: PhantomData<fn(I) -> O>,
        }
        impl<I, O> $name<I, O> {
            pub fn new(name: impl Into<String>) -> Result<Self> {
                Ok(Self {
                    key: TaskKey::new(name)?,
                    marker: PhantomData,
                })
            }
            pub fn with_version(mut self, version: impl Into<String>) -> Result<Self> {
                self.key = self.key.with_version(version)?;
                Ok(self)
            }
            pub fn key(&self) -> &TaskKey {
                &self.key
            }
        }
        impl<I, O> Clone for $name<I, O> {
            fn clone(&self) -> Self {
                Self {
                    key: self.key.clone(),
                    marker: PhantomData,
                }
            }
        }
    };
}

task_reference!(ActivityRef);
task_reference!(OrchestrationRef);

#[derive(Debug)]
pub struct Instance<O> {
    id: InstanceId,
    marker: PhantomData<fn() -> O>,
}

impl<O> Instance<O> {
    pub fn new(id: InstanceId) -> Self {
        Self {
            id,
            marker: PhantomData,
        }
    }
    pub fn id(&self) -> &InstanceId {
        &self.id
    }
}

impl<O> Clone for Instance<O> {
    fn clone(&self) -> Self {
        Self::new(self.id.clone())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize)]
pub struct EntityId {
    name: String,
    key: String,
}

impl<'de> Deserialize<'de> for EntityId {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Parts {
            name: String,
            key: String,
        }
        let parts = Parts::deserialize(deserializer)?;
        Self::new(parts.name, parts.key).map_err(serde::de::Error::custom)
    }
}

impl EntityId {
    pub fn new(name: impl Into<String>, key: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let key = key.into();
        validate_name(&name)?;
        if name.contains('@') || key.chars().any(char::is_control) {
            return Err(Error::InvalidArgument("invalid entity name or key".into()));
        }
        Ok(Self {
            name: name.to_lowercase(),
            key,
        })
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn key(&self) -> &str {
        &self.key
    }
    pub(crate) fn from_wire(value: &str) -> Result<Self> {
        let remainder = value
            .strip_prefix('@')
            .ok_or_else(|| Error::Protocol("invalid entity ID".into()))?;
        let (name, key) = remainder
            .split_once('@')
            .ok_or_else(|| Error::Protocol("invalid entity ID".into()))?;
        Self::new(name, key)
    }
}

impl std::fmt::Display for EntityId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "@{}@{}", self.name, self.key)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Payload<T> {
    NotRequested,
    Absent,
    Present(T),
}

impl<T: DeserializeOwned> Payload<T> {
    pub(crate) fn from_raw(raw: Option<&str>, requested: bool) -> Result<Self> {
        if !requested {
            return Ok(Self::NotRequested);
        }
        match raw {
            Some(raw) => Ok(Self::Present(serde_json::from_str(raw)?)),
            None => Ok(Self::Absent),
        }
    }
}

pub(crate) fn timestamp(value: chrono::DateTime<chrono::Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: value.timestamp(),
        nanos: value.timestamp_subsec_nanos() as i32,
    }
}

pub(crate) fn datetime(value: prost_types::Timestamp) -> Result<chrono::DateTime<chrono::Utc>> {
    if !(-62_135_596_800..=253_402_300_799).contains(&value.seconds) {
        return Err(Error::Protocol(
            "timestamp outside the protobuf range".into(),
        ));
    }
    if !(0..1_000_000_000).contains(&value.nanos) {
        return Err(Error::Protocol("invalid timestamp nanoseconds".into()));
    }
    chrono::DateTime::from_timestamp(value.seconds, value.nanos as u32)
        .ok_or_else(|| Error::Protocol("timestamp out of range".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_context_validates_wire_values_without_changing_them() {
        let parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
        let valid = TraceContext {
            trace_parent: parent.into(),
            trace_state: Some("vendor=opaque".into()),
        };
        valid.validate().unwrap();
        let wire = valid.clone().into_proto();
        assert_eq!(wire.trace_parent, valid.trace_parent);
        assert_eq!(wire.trace_state, valid.trace_state);
        for invalid in [
            "",
            "00-00000000000000000000000000000000-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0000000000000000-01",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-1",
            "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            "00-0123456789ABCDEF0123456789ABCDEF-0123456789abcdef-01",
        ] {
            assert!(
                TraceContext {
                    trace_parent: invalid.into(),
                    ..valid.clone()
                }
                .validate()
                .is_err()
            );
        }
        for invalid in [
            "a\nb".into(),
            "a\u{7f}b".into(),
            "\u{100}".into(),
            "x".repeat(513),
        ] {
            assert!(
                TraceContext {
                    trace_state: Some(invalid),
                    ..valid.clone()
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            TraceContext {
                trace_state: Some("x".repeat(512)),
                ..valid
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn identifiers_validate_deserialization() {
        for invalid in ["", " ", "line\nbreak", "\0"] {
            assert!(InstanceId::new(invalid).is_err());
            assert!(serde_json::from_value::<InstanceId>(serde_json::json!(invalid)).is_err());
        }
        let id = InstanceId::new("order-123").unwrap();
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"order-123\"");
        assert_eq!(
            serde_json::from_str::<InstanceId>("\"order-123\"").unwrap(),
            id
        );
    }

    #[test]
    fn entity_identity_preserves_keys_and_validates_names() {
        let id = EntityId::new("Counter", "a@b").unwrap();
        assert_eq!(id.to_string(), "@counter@a@b");
        assert_eq!(EntityId::from_wire(&id.to_string()).unwrap(), id);
        assert!(serde_json::from_str::<EntityId>(r#"{"name":"bad@name","key":"key"}"#).is_err());
        assert!(EntityId::new("counter", "a\nb").is_err());
        assert!(EntityId::new("counter", "").is_ok());
        assert_eq!(
            serde_json::from_str::<EntityId>(&serde_json::to_string(&id).unwrap()).unwrap(),
            id
        );
    }

    #[test]
    fn payload_presence_is_not_json_null() {
        assert_eq!(
            Payload::<Option<String>>::from_raw(None, true).unwrap(),
            Payload::Absent
        );
        assert_eq!(
            Payload::<Option<String>>::from_raw(Some("null"), true).unwrap(),
            Payload::Present(None)
        );
        assert_eq!(
            Payload::<String>::from_raw(None, false).unwrap(),
            Payload::NotRequested
        );
        assert!(Payload::<String>::from_raw(Some("{"), true).is_err());
    }

    #[test]
    fn timestamps_reject_invalid_wire_values() {
        for value in [
            prost_types::Timestamp {
                seconds: 0,
                nanos: -1,
            },
            prost_types::Timestamp {
                seconds: 0,
                nanos: 1_000_000_000,
            },
            prost_types::Timestamp {
                seconds: 253_402_300_800,
                nanos: 0,
            },
        ] {
            assert!(datetime(value).is_err());
        }
        let now = chrono::Utc::now();
        assert_eq!(datetime(timestamp(now)).unwrap(), now);
    }

    #[test]
    fn typed_references_do_not_require_clone_payloads() {
        struct NotClone;
        let activity = ActivityRef::<NotClone, NotClone>::new("activity").unwrap();
        assert_eq!(activity.clone().key().name(), "activity");
        assert_eq!(activity.key().version(), "");
        assert_eq!(activity.with_version("v2").unwrap().key().version(), "v2");
    }
}
