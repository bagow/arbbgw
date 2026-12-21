//! Read both outstanding receipts under the existing trade guard. There is
//! deliberately no path from a status lookup back to order submission.
use super::{get_connector, Client, ExchangeKeys, Journal, JournalOrder, OrderObservation};
use std::future::Future;

pub(super) async fn lookup(
    http: &Client,
    keys: &ExchangeKeys,
    order: &JournalOrder,
) -> anyhow::Result<Option<OrderObservation>> {
    let connector = get_connector(&order.exchange)
        .ok_or_else(|| anyhow::anyhow!("Missing connector"))?;
    let result = connector
        .query_managed(
            http,
            keys,
            &order.request,
            order.observation.order_id.as_deref(),
        )
        .await;
    // A transport failure leaves the last durable state in force.
    Ok(result.ok())
}

pub(super) async fn refresh<'a, F, Fut>(
    journal: &Journal,
    first: &'a JournalOrder,
    second: Option<&'a JournalOrder>,
    query: F,
) -> anyhow::Result<[Option<OrderObservation>; 2]>
where
    F: Fn(&'a JournalOrder) -> Fut,
    Fut: Future<Output = anyhow::Result<Option<OrderObservation>>>,
{
    let check = |order: &'a JournalOrder| {
        let query = &query;
        async move {
            if order.observation.state.terminal() {
                return Ok::<_, anyhow::Error>(None);
            }
            let Some(receipt) = query(order).await? else {
                return Ok(None);
            };
            if receipt == order.observation {
                return Ok(None);
            }
            // Persist each answer as it arrives, even if its peer is slow.
            // Validation and monotonicity checks precede any in-memory change.
            journal.observe(order, receipt.clone()).await?;
            Ok(Some(receipt))
        }
    };
    let Some(second) = second else {
        return Ok([check(first).await?, None]);
    };
    if first.exchange == second.exchange {
        return Ok([check(first).await?, check(second).await?]);
    }
    // A failure to journal one receipt must not cancel the other lookup.
    let (a, b) = tokio::join!(check(first), check(second));
    Ok([a?, b?])
}
