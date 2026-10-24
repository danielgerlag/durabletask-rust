use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll},
};

use futures::{FutureExt, future::LocalBoxFuture};
use serde::de::DeserializeOwned;

use super::state::{RawOutcome, State, TaskId, TaskStatus};
use crate::{Error, Result};

type Readiness = Rc<dyn Fn() -> Option<u64>>;
type Cancellation = Rc<dyn Fn() -> Result<()>>;

/// A scheduled durable operation. Polling only observes its result.
#[must_use = "scheduling is eager; await the task to observe its result"]
pub struct DurableTask<T> {
    future: LocalBoxFuture<'static, Result<T>>,
    readiness: Readiness,
    cancellation: Cancellation,
    runtime: Weak<RefCell<State>>,
}

impl<T> Unpin for DurableTask<T> {}

impl<T> Future for DurableTask<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.future.as_mut().poll(cx)
    }
}

impl<T> DurableTask<T> {
    /// Stop a timer, unsubscribe an event wait, or stop a retry chain.
    /// Dropping a handle cannot cancel an activity or child workflow already sent to the scheduler.
    pub fn cancel(&self) -> Result<()> {
        (self.cancellation)()
    }

    pub fn is_completed(&self) -> bool {
        (self.readiness)().is_some()
    }
}

/// The winning result and the other task. A failure can win the race.
pub enum RaceResult<A, B> {
    Left {
        result: Result<A>,
        right: DurableTask<B>,
    },
    Right {
        left: DurableTask<A>,
        result: Result<B>,
    },
}

pub(super) fn decode<T: DeserializeOwned>(raw: Option<String>) -> Result<T> {
    // JSON null decodes naturally to ()/Option<T>; a required value rejects it.
    Ok(serde_json::from_str(raw.as_deref().unwrap_or("null"))?)
}

pub(super) fn from_task<T: 'static>(
    state: &Rc<RefCell<State>>,
    id: TaskId,
    decode: impl FnOnce(Option<String>) -> Result<T> + 'static,
) -> DurableTask<T> {
    let cell = state.borrow().tasks[&id].clone();
    let ready_cell = cell.clone();
    let cancel_runtime = Rc::downgrade(state);
    let mut decode = Some(decode);
    DurableTask {
        future: futures::future::poll_fn(move |cx| {
            let outcome = {
                let mut cell = cell.borrow_mut();
                match &cell.status {
                    TaskStatus::Pending => {
                        cell.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                    TaskStatus::Ready(outcome) => outcome.clone(),
                }
            };
            let Some(decode) = decode.take() else {
                return Poll::Ready(Err(Error::Protocol(
                    "durable task polled after completion".into(),
                )));
            };
            Poll::Ready(match outcome {
                RawOutcome::Success(raw) => decode(raw),
                RawOutcome::Failure(failure) => Err(failure.into()),
                RawOutcome::Canceled => Err(Error::Canceled),
            })
        })
        .boxed_local(),
        readiness: Rc::new(move || ready_cell.borrow().order),
        cancellation: Rc::new(move || {
            let state = cancel_runtime
                .upgrade()
                .ok_or_else(|| Error::Protocol("replay context is closed".into()))?;
            state.borrow_mut().cancel(id)
        }),
        runtime: Rc::downgrade(state),
    }
}

fn cancel_all(cancellations: &[Cancellation]) -> Result<()> {
    let mut error = None;
    for cancel in cancellations {
        if let Err(next) = cancel()
            && error.is_none()
        {
            error = Some(next);
        }
    }
    error.map_or(Ok(()), Err)
}

pub(super) fn join_all<T: 'static>(
    state: &Rc<RefCell<State>>,
    tasks: Vec<DurableTask<T>>,
) -> DurableTask<Vec<T>> {
    let runtime = Rc::downgrade(state);
    let same_runtime = tasks.iter().all(|task| task.runtime.ptr_eq(&runtime));
    let readiness: Vec<_> = tasks.iter().map(|task| task.readiness.clone()).collect();
    let cancellation: Vec<_> = tasks.iter().map(|task| task.cancellation.clone()).collect();
    let empty_order = state.borrow().order;
    DurableTask {
        future: async move {
            if !same_runtime {
                return Err(Error::InvalidArgument(
                    "cannot join tasks from different replay contexts".into(),
                ));
            }
            futures::future::join_all(tasks).await.into_iter().collect()
        }
        .boxed_local(),
        readiness: Rc::new(move || {
            if !same_runtime {
                return Some(empty_order);
            }
            readiness
                .iter()
                .map(|ready| ready())
                .collect::<Option<Vec<_>>>()
                .map(|orders| orders.into_iter().max().unwrap_or(empty_order))
        }),
        cancellation: Rc::new(move || cancel_all(&cancellation)),
        runtime,
    }
}

pub(super) fn race<A: 'static, B: 'static>(
    state: &Rc<RefCell<State>>,
    left: DurableTask<A>,
    right: DurableTask<B>,
) -> DurableTask<RaceResult<A, B>> {
    let runtime = Rc::downgrade(state);
    let same_runtime = left.runtime.ptr_eq(&runtime) && right.runtime.ptr_eq(&runtime);
    let initial_order = state.borrow().order;
    let left_ready = left.readiness.clone();
    let right_ready = right.readiness.clone();
    let lready = left_ready.clone();
    let rready = right_ready.clone();
    let cancellation = vec![left.cancellation.clone(), right.cancellation.clone()];
    let mut left = Some(left);
    let mut right = Some(right);
    let observed_order = Rc::new(Cell::new(None));
    let output_order = observed_order.clone();
    DurableTask {
        future: futures::future::poll_fn(move |cx| {
            if !same_runtime {
                return Poll::Ready(Err(Error::InvalidArgument(
                    "cannot race tasks from different replay contexts".into(),
                )));
            }
            let (Some(left_task), Some(right_task)) = (left.as_mut(), right.as_mut()) else {
                return Poll::Ready(Err(Error::Protocol("race polled after completion".into())));
            };
            let left_wins = match (lready(), rready()) {
                (Some(l), Some(r)) => l <= r,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => {
                    // Readiness is independent of polling. Pending tasks only
                    // register the continuation's waker here.
                    let _ = Pin::new(left_task).poll(cx);
                    let _ = Pin::new(right_task).poll(cx);
                    return Poll::Pending;
                }
            };
            if left_wins {
                match Pin::new(left_task).poll(cx) {
                    Poll::Ready(result) => {
                        observed_order.set(lready());
                        left.take();
                        Poll::Ready(Ok(RaceResult::Left {
                            result,
                            right: right.take().expect("race owns its right task"),
                        }))
                    }
                    Poll::Pending => Poll::Pending,
                }
            } else {
                match Pin::new(right_task).poll(cx) {
                    Poll::Ready(result) => {
                        observed_order.set(rready());
                        right.take();
                        Poll::Ready(Ok(RaceResult::Right {
                            left: left.take().expect("race owns its left task"),
                            result,
                        }))
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        })
        .boxed_local(),
        readiness: Rc::new(move || {
            if !same_runtime {
                return Some(initial_order);
            }
            output_order
                .get()
                .or_else(|| match (left_ready(), right_ready()) {
                    (Some(l), Some(r)) => Some(l.min(r)),
                    (l, r) => l.or(r),
                })
        }),
        cancellation: Rc::new(move || cancel_all(&cancellation)),
        runtime,
    }
}
