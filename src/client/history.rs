use super::*;

#[derive(Clone, Debug)]
pub struct HistoryOptions {
    pub execution_id: Option<ExecutionId>,
    /// Whether to include payloads in the returned history. The service always
    /// sends them, so this option does not reduce network traffic.
    pub include_payloads: bool,
    /// Fails rather than silently truncating history when this limit is exceeded.
    pub max_events: usize,
    /// Timeout for reading the entire stream, not just the first response.
    pub timeout: Duration,
    pub cancellation: Option<CancellationToken>,
}

impl Default for HistoryOptions {
    fn default() -> Self {
        Self {
            execution_id: None,
            include_payloads: true,
            max_events: 10_000,
            timeout: RPC_TIMEOUT,
            cancellation: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryEvent {
    pub event_id: i32,
    pub timestamp: DateTime<Utc>,
    pub kind: HistoryEventKind,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryInstance {
    pub instance_id: InstanceId,
    pub execution_id: Option<ExecutionId>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryParent {
    pub task_scheduled_id: i32,
    pub name: Option<String>,
    pub version: Option<String>,
    pub instance: Option<HistoryInstance>,
}

pub use crate::TraceContext as HistoryTrace;

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryTask {
    pub name: String,
    pub version: Option<String>,
    pub input: Payload<Value>,
    pub tags: BTreeMap<String, String>,
    pub trace: Option<HistoryTrace>,
}

/// History events returned by the client, without generated protobuf types.
#[derive(Clone, Debug, PartialEq)]
pub enum HistoryEventKind {
    ExecutionStarted {
        task: HistoryTask,
        instance: HistoryInstance,
        parent: Option<HistoryParent>,
        scheduled_start: Option<DateTime<Utc>>,
        orchestration_span_id: Option<String>,
    },
    ExecutionCompleted {
        status: RuntimeStatus,
        result: Payload<Value>,
        failure: Option<TaskFailure>,
    },
    ExecutionTerminated {
        input: Payload<Value>,
        recursive: bool,
    },
    TaskScheduled(HistoryTask),
    TaskCompleted {
        task_scheduled_id: i32,
        result: Payload<Value>,
    },
    TaskFailed {
        task_scheduled_id: i32,
        failure: TaskFailure,
    },
    SubOrchestrationCreated {
        instance_id: InstanceId,
        task: HistoryTask,
    },
    SubOrchestrationCompleted {
        task_scheduled_id: i32,
        result: Payload<Value>,
    },
    SubOrchestrationFailed {
        task_scheduled_id: i32,
        failure: TaskFailure,
    },
    TimerCreated {
        fire_at: DateTime<Utc>,
    },
    TimerFired {
        timer_id: i32,
        fire_at: DateTime<Utc>,
    },
    OrchestratorStarted,
    OrchestratorCompleted,
    EventSent {
        instance_id: InstanceId,
        name: String,
        input: Payload<Value>,
    },
    EventRaised {
        name: String,
        input: Payload<Value>,
    },
    Generic {
        /// Generic event data is not necessarily JSON.
        data: Payload<String>,
    },
    HistoryState(Box<InstanceMetadata>),
    ContinueAsNew {
        input: Payload<Value>,
    },
    ExecutionSuspended {
        reason: Option<String>,
    },
    ExecutionResumed {
        reason: Option<String>,
    },
    EntityOperationSignaled {
        request_id: String,
        operation: String,
        scheduled_time: Option<DateTime<Utc>>,
        input: Payload<Value>,
        target: Option<EntityId>,
    },
    EntityOperationCalled {
        request_id: String,
        operation: String,
        scheduled_time: Option<DateTime<Utc>>,
        input: Payload<Value>,
        parent_instance_id: Option<InstanceId>,
        parent_execution_id: Option<ExecutionId>,
        target: Option<EntityId>,
    },
    EntityOperationCompleted {
        request_id: String,
        output: Payload<Value>,
    },
    EntityOperationFailed {
        request_id: String,
        failure: TaskFailure,
    },
    EntityLockRequested {
        critical_section_id: String,
        lock_set: Vec<EntityId>,
        position: i32,
        parent_instance_id: Option<InstanceId>,
    },
    EntityLockGranted {
        critical_section_id: String,
    },
    EntityUnlockSent {
        critical_section_id: String,
        parent_instance_id: Option<InstanceId>,
        target: Option<EntityId>,
    },
    ExecutionRewound {
        reason: Option<String>,
        parent_execution_id: Option<ExecutionId>,
        instance_id: Option<InstanceId>,
        name: Option<String>,
        version: Option<String>,
        input: Payload<Value>,
        parent: Option<HistoryParent>,
        tags: BTreeMap<String, String>,
        trace: Option<HistoryTrace>,
    },
}

impl Client {
    /// Reads one execution's complete history, in the order supplied by the
    /// service. Omit `execution_id` to request the service's current execution.
    /// History is not paginated. Exceeding the local event-count limit returns an error.
    pub async fn history(
        &self,
        id: &InstanceId,
        options: HistoryOptions,
    ) -> Result<Vec<HistoryEvent>> {
        validate_timeout(options.timeout)?;
        if options.max_events == 0 {
            return Err(Error::InvalidArgument(
                "history max_events must be positive".into(),
            ));
        }
        cancelable(options.cancellation.as_ref(), async {
            with_deadline(options.timeout, async {
                let mut stream = self
                    .invoke(
                        proto::StreamInstanceHistoryRequest {
                            instance_id: id.to_string(),
                            execution_id: options.execution_id.map(String::from),
                            for_work_item_processing: false,
                        },
                        options.timeout,
                        |mut client, request| async move {
                            client.stream_instance_history(request).await
                        },
                    )
                    .await?;
                let mut events = Vec::new();
                while let Some(chunk) = stream.message().await.map_err(rpc_error)? {
                    append_chunk(
                        &mut events,
                        chunk,
                        options.max_events,
                        options.include_payloads,
                    )?;
                }
                Ok(events)
            })
            .await
        })
        .await
    }
}

fn append_chunk(
    events: &mut Vec<HistoryEvent>,
    chunk: proto::HistoryChunk,
    max_events: usize,
    include_payloads: bool,
) -> Result<()> {
    if events.len() > max_events || chunk.events.len() > max_events - events.len() {
        return Err(Error::InvalidArgument(
            "history exceeds max_events; increase the limit to read this execution".into(),
        ));
    }
    for event in chunk.events {
        events.push(history_event(event, include_payloads)?);
    }
    Ok(())
}

fn history_event(event: proto::HistoryEvent, include_payloads: bool) -> Result<HistoryEvent> {
    use proto::history_event::EventType as Wire;

    let payload = |value: Option<String>| Payload::from_raw(value.as_deref(), include_payloads);
    let kind = match event
        .event_type
        .ok_or_else(|| Error::Protocol("history event has no recognized event type".into()))?
    {
        Wire::ExecutionStarted(value) => HistoryEventKind::ExecutionStarted {
            task: history_task(
                value.name,
                value.version,
                value.input,
                value.tags,
                value.parent_trace_context,
                include_payloads,
            )?,
            instance: history_instance(value.orchestration_instance.ok_or_else(|| {
                Error::Protocol("execution-started event has no instance identity".into())
            })?)?,
            parent: value.parent_instance.map(history_parent).transpose()?,
            scheduled_start: value.scheduled_start_timestamp.map(datetime).transpose()?,
            orchestration_span_id: value.orchestration_span_id,
        },
        Wire::ExecutionCompleted(value) => HistoryEventKind::ExecutionCompleted {
            status: RuntimeStatus::try_from(value.orchestration_status)?,
            result: payload(value.result)?,
            failure: value
                .failure_details
                .map(TaskFailure::from_proto)
                .transpose()?,
        },
        Wire::ExecutionTerminated(value) => HistoryEventKind::ExecutionTerminated {
            input: payload(value.input)?,
            recursive: value.recurse,
        },
        Wire::TaskScheduled(value) => HistoryEventKind::TaskScheduled(history_task(
            value.name,
            value.version,
            value.input,
            value.tags,
            value.parent_trace_context,
            include_payloads,
        )?),
        Wire::TaskCompleted(value) => HistoryEventKind::TaskCompleted {
            task_scheduled_id: value.task_scheduled_id,
            result: payload(value.result)?,
        },
        Wire::TaskFailed(value) => HistoryEventKind::TaskFailed {
            task_scheduled_id: value.task_scheduled_id,
            failure: required_failure(value.failure_details)?,
        },
        Wire::SubOrchestrationInstanceCreated(value) => HistoryEventKind::SubOrchestrationCreated {
            instance_id: wire_instance_id(value.instance_id)?,
            task: history_task(
                value.name,
                value.version,
                value.input,
                value.tags,
                value.parent_trace_context,
                include_payloads,
            )?,
        },
        Wire::SubOrchestrationInstanceCompleted(value) => {
            HistoryEventKind::SubOrchestrationCompleted {
                task_scheduled_id: value.task_scheduled_id,
                result: payload(value.result)?,
            }
        }
        Wire::SubOrchestrationInstanceFailed(value) => HistoryEventKind::SubOrchestrationFailed {
            task_scheduled_id: value.task_scheduled_id,
            failure: required_failure(value.failure_details)?,
        },
        Wire::TimerCreated(value) => HistoryEventKind::TimerCreated {
            fire_at: required_date(value.fire_at)?,
        },
        Wire::TimerFired(value) => HistoryEventKind::TimerFired {
            timer_id: value.timer_id,
            fire_at: required_date(value.fire_at)?,
        },
        Wire::OrchestratorStarted(_) => HistoryEventKind::OrchestratorStarted,
        Wire::OrchestratorCompleted(_) => HistoryEventKind::OrchestratorCompleted,
        Wire::EventSent(value) => HistoryEventKind::EventSent {
            instance_id: wire_instance_id(value.instance_id)?,
            name: value.name,
            input: payload(value.input)?,
        },
        Wire::EventRaised(value) => HistoryEventKind::EventRaised {
            name: value.name,
            input: payload(value.input)?,
        },
        Wire::GenericEvent(value) => HistoryEventKind::Generic {
            data: if include_payloads {
                value.data.map_or(Payload::Absent, Payload::Present)
            } else {
                Payload::NotRequested
            },
        },
        Wire::HistoryState(value) => HistoryEventKind::HistoryState(Box::new(instance_metadata(
            value.orchestration_state.ok_or_else(|| {
                Error::Protocol("history-state event has no orchestration state".into())
            })?,
            include_payloads,
        )?)),
        Wire::ContinueAsNew(value) => HistoryEventKind::ContinueAsNew {
            input: payload(value.input)?,
        },
        Wire::ExecutionSuspended(value) => HistoryEventKind::ExecutionSuspended {
            reason: value.input,
        },
        Wire::ExecutionResumed(value) => HistoryEventKind::ExecutionResumed {
            reason: value.input,
        },
        Wire::EntityOperationSignaled(value) => HistoryEventKind::EntityOperationSignaled {
            request_id: value.request_id,
            operation: value.operation,
            scheduled_time: value.scheduled_time.map(datetime).transpose()?,
            input: payload(value.input)?,
            target: value
                .target_instance_id
                .as_deref()
                .map(wire_entity_id)
                .transpose()?,
        },
        Wire::EntityOperationCalled(value) => HistoryEventKind::EntityOperationCalled {
            request_id: value.request_id,
            operation: value.operation,
            scheduled_time: value.scheduled_time.map(datetime).transpose()?,
            input: payload(value.input)?,
            parent_instance_id: value.parent_instance_id.map(wire_instance_id).transpose()?,
            parent_execution_id: value
                .parent_execution_id
                .map(wire_execution_id)
                .transpose()?,
            target: value
                .target_instance_id
                .as_deref()
                .map(wire_entity_id)
                .transpose()?,
        },
        Wire::EntityOperationCompleted(value) => HistoryEventKind::EntityOperationCompleted {
            request_id: value.request_id,
            output: payload(value.output)?,
        },
        Wire::EntityOperationFailed(value) => HistoryEventKind::EntityOperationFailed {
            request_id: value.request_id,
            failure: required_failure(value.failure_details)?,
        },
        Wire::EntityLockRequested(value) => HistoryEventKind::EntityLockRequested {
            critical_section_id: value.critical_section_id,
            lock_set: value
                .lock_set
                .iter()
                .map(|value| wire_entity_id(value))
                .collect::<Result<_>>()?,
            position: value.position,
            parent_instance_id: value.parent_instance_id.map(wire_instance_id).transpose()?,
        },
        Wire::EntityLockGranted(value) => HistoryEventKind::EntityLockGranted {
            critical_section_id: value.critical_section_id,
        },
        Wire::EntityUnlockSent(value) => HistoryEventKind::EntityUnlockSent {
            critical_section_id: value.critical_section_id,
            parent_instance_id: value.parent_instance_id.map(wire_instance_id).transpose()?,
            target: value
                .target_instance_id
                .as_deref()
                .map(wire_entity_id)
                .transpose()?,
        },
        Wire::ExecutionRewound(value) => HistoryEventKind::ExecutionRewound {
            reason: value.reason,
            parent_execution_id: value
                .parent_execution_id
                .map(wire_execution_id)
                .transpose()?,
            instance_id: value.instance_id.map(wire_instance_id).transpose()?,
            name: value.name,
            version: value.version,
            input: payload(value.input)?,
            parent: value.parent_instance.map(history_parent).transpose()?,
            tags: value.tags.into_iter().collect(),
            trace: value.parent_trace_context.map(history_trace),
        },
    };
    Ok(HistoryEvent {
        event_id: event.event_id,
        timestamp: required_date(event.timestamp)?,
        kind,
    })
}

fn history_task(
    name: String,
    version: Option<String>,
    input: Option<String>,
    tags: std::collections::HashMap<String, String>,
    trace: Option<proto::TraceContext>,
    include_payloads: bool,
) -> Result<HistoryTask> {
    validate_name(&name)
        .map_err(|_| Error::Protocol("history contains an invalid task name".into()))?;
    Ok(HistoryTask {
        name,
        version,
        input: Payload::from_raw(input.as_deref(), include_payloads)?,
        tags: tags.into_iter().collect(),
        trace: trace.map(history_trace),
    })
}

fn history_instance(value: proto::OrchestrationInstance) -> Result<HistoryInstance> {
    Ok(HistoryInstance {
        instance_id: wire_instance_id(value.instance_id)?,
        execution_id: value.execution_id.map(wire_execution_id).transpose()?,
    })
}

fn history_parent(value: proto::ParentInstanceInfo) -> Result<HistoryParent> {
    Ok(HistoryParent {
        task_scheduled_id: value.task_scheduled_id,
        name: value.name,
        version: value.version,
        instance: value
            .orchestration_instance
            .map(history_instance)
            .transpose()?,
    })
}

fn history_trace(value: proto::TraceContext) -> HistoryTrace {
    HistoryTrace {
        trace_parent: value.trace_parent,
        trace_state: value.trace_state,
    }
}

fn required_date(value: Option<prost_types::Timestamp>) -> Result<DateTime<Utc>> {
    datetime(value.ok_or_else(|| Error::Protocol("history event is missing a timestamp".into()))?)
}

fn required_failure(value: Option<proto::TaskFailureDetails>) -> Result<TaskFailure> {
    TaskFailure::from_proto(
        value.ok_or_else(|| {
            Error::Protocol("history failure event has no failure details".into())
        })?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::history_event::EventType as Wire;

    fn event(kind: Wire) -> proto::HistoryEvent {
        proto::HistoryEvent {
            event_id: 17,
            timestamp: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 123,
            }),
            event_type: Some(kind),
        }
    }

    fn failure() -> Option<proto::TaskFailureDetails> {
        Some(
            TaskFailure::new("TestFailure", "test message")
                .non_retriable()
                .into_proto(),
        )
    }

    #[test]
    fn execution_history_preserves_identity_parent_and_task_data() {
        let scheduled = DateTime::from_timestamp(1_800_000_000, 987).unwrap();
        let raw = event(Wire::ExecutionStarted(proto::ExecutionStartedEvent {
            name: "test-workflow".into(),
            version: Some("v2".into()),
            input: Some("null".into()),
            orchestration_instance: Some(proto::OrchestrationInstance {
                instance_id: "instance-1".into(),
                execution_id: Some("execution-1".into()),
            }),
            parent_instance: Some(proto::ParentInstanceInfo {
                task_scheduled_id: 3,
                name: Some("parent-workflow".into()),
                version: Some("v1".into()),
                orchestration_instance: Some(proto::OrchestrationInstance {
                    instance_id: "parent-1".into(),
                    execution_id: Some("parent-execution-1".into()),
                }),
            }),
            scheduled_start_timestamp: Some(timestamp(scheduled)),
            tags: [("key".into(), "value".into())].into_iter().collect(),
            ..Default::default()
        }));
        let mapped = history_event(raw, true).unwrap();
        assert_eq!(mapped.event_id, 17);
        assert_eq!(mapped.timestamp.timestamp_subsec_nanos(), 123);
        let HistoryEventKind::ExecutionStarted {
            task,
            instance,
            parent,
            scheduled_start,
            ..
        } = mapped.kind
        else {
            panic!("expected execution-started");
        };
        assert_eq!(task.name, "test-workflow");
        assert_eq!(task.version.as_deref(), Some("v2"));
        assert_eq!(task.input, Payload::Present(Value::Null));
        assert_eq!(task.tags["key"], "value");
        assert_eq!(instance.instance_id.as_str(), "instance-1");
        assert_eq!(instance.execution_id.unwrap().as_str(), "execution-1");
        assert_eq!(
            parent.unwrap().instance.unwrap().instance_id.as_str(),
            "parent-1"
        );
        assert_eq!(scheduled_start, Some(scheduled));
    }

    #[test]
    fn every_supported_wire_event_has_a_domain_mapping() {
        let date = Some(prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        });
        let events = vec![
            Wire::ExecutionStarted(proto::ExecutionStartedEvent {
                name: "test-workflow".into(),
                orchestration_instance: Some(proto::OrchestrationInstance {
                    instance_id: "instance-1".into(),
                    execution_id: None,
                }),
                ..Default::default()
            }),
            Wire::ExecutionCompleted(proto::ExecutionCompletedEvent {
                orchestration_status: RuntimeStatus::Completed.into_wire(),
                ..Default::default()
            }),
            Wire::ExecutionTerminated(Default::default()),
            Wire::TaskScheduled(proto::TaskScheduledEvent {
                name: "test-activity".into(),
                ..Default::default()
            }),
            Wire::TaskCompleted(Default::default()),
            Wire::TaskFailed(proto::TaskFailedEvent {
                failure_details: failure(),
                ..Default::default()
            }),
            Wire::SubOrchestrationInstanceCreated(proto::SubOrchestrationInstanceCreatedEvent {
                instance_id: "child-1".into(),
                name: "child-workflow".into(),
                ..Default::default()
            }),
            Wire::SubOrchestrationInstanceCompleted(Default::default()),
            Wire::SubOrchestrationInstanceFailed(proto::SubOrchestrationInstanceFailedEvent {
                failure_details: failure(),
                ..Default::default()
            }),
            Wire::TimerCreated(proto::TimerCreatedEvent { fire_at: date }),
            Wire::TimerFired(proto::TimerFiredEvent {
                fire_at: date,
                timer_id: 4,
            }),
            Wire::OrchestratorStarted(Default::default()),
            Wire::OrchestratorCompleted(Default::default()),
            Wire::EventSent(proto::EventSentEvent {
                instance_id: "instance-1".into(),
                ..Default::default()
            }),
            Wire::EventRaised(Default::default()),
            Wire::GenericEvent(Default::default()),
            Wire::HistoryState(proto::HistoryStateEvent {
                orchestration_state: Some(proto::OrchestrationState {
                    instance_id: "instance-1".into(),
                    name: "test-workflow".into(),
                    ..Default::default()
                }),
            }),
            Wire::ContinueAsNew(Default::default()),
            Wire::ExecutionSuspended(Default::default()),
            Wire::ExecutionResumed(Default::default()),
            Wire::EntityOperationSignaled(Default::default()),
            Wire::EntityOperationCalled(Default::default()),
            Wire::EntityOperationCompleted(Default::default()),
            Wire::EntityOperationFailed(proto::EntityOperationFailedEvent {
                failure_details: failure(),
                ..Default::default()
            }),
            Wire::EntityLockRequested(Default::default()),
            Wire::EntityLockGranted(Default::default()),
            Wire::EntityUnlockSent(Default::default()),
            Wire::ExecutionRewound(Default::default()),
        ];
        assert_eq!(events.len(), 28);
        let mapped = events
            .into_iter()
            .map(|kind| history_event(event(kind), true))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let variants: std::collections::HashSet<_> = mapped
            .iter()
            .map(|value| std::mem::discriminant(&value.kind))
            .collect();
        assert_eq!(variants.len(), 28);
    }

    #[test]
    fn history_payload_projection_preserves_absent_null_and_not_requested() {
        for (raw, expected) in [
            (None, Payload::Absent),
            (Some("null".into()), Payload::Present(Value::Null)),
        ] {
            let raw = event(Wire::TaskCompleted(proto::TaskCompletedEvent {
                task_scheduled_id: 7,
                result: raw,
            }));
            assert_eq!(
                history_event(raw, true).unwrap().kind,
                HistoryEventKind::TaskCompleted {
                    task_scheduled_id: 7,
                    result: expected
                }
            );
        }
        let raw = event(Wire::TaskCompleted(proto::TaskCompletedEvent {
            task_scheduled_id: 7,
            result: Some("not JSON".into()),
        }));
        assert!(matches!(
            history_event(raw.clone(), true),
            Err(Error::Serialization(_))
        ));
        assert_eq!(
            history_event(raw, false).unwrap().kind,
            HistoryEventKind::TaskCompleted {
                task_scheduled_id: 7,
                result: Payload::NotRequested
            }
        );
    }

    #[test]
    fn diagnostic_history_strings_are_not_mistaken_for_json_payloads() {
        let raw = event(Wire::ExecutionSuspended(proto::ExecutionSuspendedEvent {
            input: Some("operator reason".into()),
        }));
        assert_eq!(
            history_event(raw, true).unwrap().kind,
            HistoryEventKind::ExecutionSuspended {
                reason: Some("operator reason".into())
            }
        );
        let raw = event(Wire::GenericEvent(proto::GenericEvent {
            data: Some("opaque data".into()),
        }));
        assert_eq!(
            history_event(raw.clone(), true).unwrap().kind,
            HistoryEventKind::Generic {
                data: Payload::Present("opaque data".into())
            }
        );
        assert_eq!(
            history_event(raw, false).unwrap().kind,
            HistoryEventKind::Generic {
                data: Payload::NotRequested
            }
        );
    }

    #[test]
    fn malformed_history_fails_instead_of_becoming_an_unknown_or_success_event() {
        for raw in [
            proto::HistoryEvent::default(),
            proto::HistoryEvent {
                timestamp: None,
                ..event(Wire::OrchestratorStarted(Default::default()))
            },
            event(Wire::TimerCreated(Default::default())),
            event(Wire::TaskFailed(Default::default())),
            event(Wire::HistoryState(Default::default())),
            event(Wire::ExecutionStarted(Default::default())),
            event(Wire::ExecutionCompleted(proto::ExecutionCompletedEvent {
                orchestration_status: 900,
                ..Default::default()
            })),
        ] {
            assert!(matches!(history_event(raw, true), Err(Error::Protocol(_))));
        }
        let mut invalid_failure = failure().unwrap();
        invalid_failure
            .properties
            .insert("invalid".into(), prost_types::Value { kind: None });
        assert!(matches!(
            history_event(
                event(Wire::TaskFailed(proto::TaskFailedEvent {
                    failure_details: Some(invalid_failure),
                    ..Default::default()
                })),
                true
            ),
            Err(Error::Protocol(_))
        ));
    }

    #[test]
    fn chunk_accumulation_preserves_order_and_rejects_truncation() {
        let first = event(Wire::OrchestratorStarted(Default::default()));
        let second = proto::HistoryEvent {
            event_id: 18,
            ..event(Wire::OrchestratorCompleted(Default::default()))
        };
        let mut events = Vec::new();
        append_chunk(
            &mut events,
            proto::HistoryChunk {
                events: vec![first],
            },
            2,
            true,
        )
        .unwrap();
        append_chunk(
            &mut events,
            proto::HistoryChunk {
                events: vec![second.clone()],
            },
            2,
            true,
        )
        .unwrap();
        assert_eq!(
            events
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![17, 18]
        );
        assert!(matches!(
            append_chunk(
                &mut events,
                proto::HistoryChunk {
                    events: vec![second]
                },
                2,
                true
            ),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(events.len(), 2);
    }
}
