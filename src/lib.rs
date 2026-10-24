#![doc = include_str!("../README.md")]

pub mod client;
mod connection;
pub mod entity;
mod error;
pub mod orchestration;
mod types;
mod worker;

pub use async_trait::async_trait;
pub use connection::Connection;
pub use entity::{Entity, EntityContext};
pub use error::{Error, Result, TaskFailure};
pub use orchestration::{Completion, OrchestrationContext, WorkflowResult};
pub use tokio_util::sync::CancellationToken;
pub use types::{
    ActivityRef, EntityId, ExecutionId, Instance, InstanceId, OrchestrationRef, Payload, TaskKey,
    TraceContext,
};
pub use worker::{ActivityContext, Worker, WorkerOptions};

#[allow(clippy::enum_variant_names)]
pub(crate) mod proto {
    tonic::include_proto!("_");
}
