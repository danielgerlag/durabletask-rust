use durabletask::{
    ActivityRef, Completion, OrchestrationContext, OrchestrationRef, Result, Worker, WorkflowResult,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct Order {
    pub id: String,
}

#[derive(Serialize, Deserialize)]
struct OrderUpdate {
    order: Order,
    status: String,
}

pub fn reference() -> Result<OrchestrationRef<Order, String>> {
    OrchestrationRef::new("OrderWorkflow")
}

pub fn register(worker: &mut Worker) -> Result<()> {
    worker.register_activity(
        &ActivityRef::new("ReportStatus")?,
        |_, update: OrderUpdate| async move {
            println!("Activity: {} is {}.", update.order.id, update.status);
            Ok(())
        },
    )?;
    worker.register_orchestration(&reference()?, order_workflow)
}

async fn order_workflow(context: OrchestrationContext, order: Order) -> WorkflowResult<String> {
    report(&context, &order, "placed").await?;

    context.wait_for_event::<()>("paid")?.await?;
    report(&context, &order, "paid").await?;

    context.wait_for_event::<()>("shipped")?.await?;
    report(&context, &order, "shipped").await?;

    context.wait_for_event::<()>("delivered")?.await?;
    report(&context, &order, "delivered").await?;

    Ok(Completion::Complete(format!(
        "Order {} delivered.",
        order.id
    )))
}

async fn report(context: &OrchestrationContext, order: &Order, status: &str) -> Result<()> {
    context
        .call_activity(
            &ActivityRef::<OrderUpdate, ()>::new("ReportStatus")?,
            OrderUpdate {
                order: order.clone(),
                status: status.to_owned(),
            },
        )?
        .await?;
    context.set_custom_status(status)
}
