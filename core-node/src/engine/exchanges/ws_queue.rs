//! An entry can expire only BEFORE the socket actor starts the write. A timeout,
//! closed channel or disconnect after that point can never prove a zero fill.
use serde_json::Value;
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{timeout_at, Instant as TokioInstant};

pub(super) type ResponseSender = oneshot::Sender<Value>;
pub(super) type RequestSender = mpsc::Sender<QueuedRequest>;

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const CANCELLED: u8 = 2;
// Do not bridge a gap longer than the scanner's continuous confirmation budget.
const ENTRY_MAX_DELAY: Duration = Duration::from_millis(250);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Failure {
    NotSent(&'static str),
    Unknown(&'static str),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent(msg) => write!(f, "not sent: {msg}"),
            Self::Unknown(msg) => write!(f, "outcome unknown: {msg}"),
        }
    }
}

#[derive(Clone)]
struct WritePermit {
    since: Option<Instant>,
    phase: Arc<AtomicU8>,
}

impl WritePermit {
    fn new(since: Option<Instant>) -> Self {
        Self {
            since,
            phase: Arc::new(AtomicU8::new(QUEUED)),
        }
    }

    fn claim(&self, next: u8) -> bool {
        self.phase
            .compare_exchange(QUEUED, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

pub(super) struct QueuedRequest {
    id: String,
    payload: String,
    enqueued: Instant,
    response: ResponseSender,
    permit: WritePermit,
}

impl QueuedRequest {
    /// Called once by the single socket owner, immediately before pending.insert
    /// and ws.send. Dropping the sender here wakes the caller without a write.
    pub(super) fn begin(
        self,
        connected: Instant,
    ) -> Option<(String, String, Instant, ResponseSender)> {
        if self.response.is_closed() {
            return None;
        }
        if self
            .permit
            .since
            .is_some_and(|since| since < connected || since.elapsed() >= ENTRY_MAX_DELAY)
            || !self.permit.claim(STARTED)
        {
            return None;
        }
        Some((self.id, self.payload, self.enqueued, self.response))
    }
}

/// Both managed entry legs share the clock set just before the journal commit.
/// Queries and reduce-only orders have no entry deadline.
pub(super) async fn request(
    tx: &RequestSender,
    id: String,
    payload: String,
    wait: Duration,
    entry_since: Option<Instant>,
) -> Result<Value, Failure> {
    let enqueued = Instant::now();
    if entry_since.is_some_and(|t| t.elapsed() >= ENTRY_MAX_DELAY) {
        return Err(Failure::NotSent("expired before enqueue"));
    }
    let permit = WritePermit::new(entry_since);
    let (response, mut rx) = oneshot::channel();
    tx.try_send(QueuedRequest {
        id,
        payload,
        enqueued,
        response,
        permit: permit.clone(),
    })
    .map_err(|_| Failure::NotSent("WS queue full or closed"))?;
    let end = TokioInstant::from_std(enqueued + wait);
    let result = if let Some(since) = entry_since {
        let until = TokioInstant::from_std(since + ENTRY_MAX_DELAY).min(end);
        match timeout_at(until, &mut rx).await {
            Err(_) if permit.claim(CANCELLED) => {
                return Err(Failure::NotSent("expired in WS queue"))
            }
            Err(_) => timeout_at(end, rx).await, // write already started
            response => response,
        }
    } else {
        timeout_at(end, rx).await
    };
    match result {
        Ok(Ok(response)) => Ok(response),
        // Also resolve an unwritten close if its normal response deadline
        // expires before the actor can pick it up. Never infer this from a
        // timeout alone. Only winning this race revokes write permission.
        Ok(Err(_)) | Err(_) if permit.claim(CANCELLED) => {
            Err(Failure::NotSent("WS request withdrawn before write"))
        }
        Ok(Err(_)) => Err(Failure::Unknown("WS response sender dropped")),
        Err(_) => Err(Failure::Unknown("WS response timeout")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn dispatch(tx: &RequestSender, since: Option<Instant>) -> Result<Value, Failure> {
        request(
            tx,
            "test".into(),
            "{}".into(),
            Duration::from_secs(2),
            since,
        )
        .await
    }

    #[tokio::test]
    async fn old_session_never_writes_entry_but_does_not_expire_reduce_only() {
        let (tx, mut rx) = mpsc::channel::<QueuedRequest>(2);
        let before = Instant::now();
        let connected = before + Duration::from_millis(1);
        let (result, ()) = tokio::join!(dispatch(&tx, Some(before)), async {
            assert!(rx.recv().await.unwrap().begin(connected).is_none());
        });
        assert!(matches!(result, Err(Failure::NotSent(_))));
        let (result, ()) = tokio::join!(dispatch(&tx, None), async {
            let (_, _, _, sender) = rx.recv().await.unwrap().begin(connected).unwrap();
            sender.send(Value::Bool(true)).unwrap();
        });
        assert_eq!(result, Ok(Value::Bool(true)));
    }

    #[tokio::test]
    async fn expiry_and_closed_queue_prove_no_write() {
        let (tx, mut rx) = mpsc::channel(1);
        assert!(matches!(
            dispatch(&tx, Some(Instant::now() - ENTRY_MAX_DELAY)).await,
            Err(Failure::NotSent(_))
        ));
        assert!(rx.try_recv().is_err());
        drop(rx);
        assert!(matches!(
            dispatch(&tx, Some(Instant::now())).await,
            Err(Failure::NotSent(_))
        ));
    }

    #[tokio::test]
    async fn lost_ack_is_never_an_entry_rejection() {
        let (tx, mut rx) = mpsc::channel::<QueuedRequest>(1);
        let connected = Instant::now();
        let (result, ()) = tokio::join!(dispatch(&tx, Some(Instant::now())), async {
            let (_, _, _, sender) = rx.recv().await.unwrap().begin(connected).unwrap();
            drop(sender);
        });
        assert!(matches!(result, Err(Failure::Unknown(_))));
    }

    #[tokio::test]
    async fn caller_timeout_before_dequeue_revokes_write_permission() {
        let (tx, mut rx) = mpsc::channel(1);
        let connected = Instant::now();
        let result = request(
            &tx,
            "test".into(),
            "{}".into(),
            Duration::ZERO,
            Some(Instant::now()),
        )
        .await;
        assert!(matches!(result, Err(Failure::NotSent(_))));
        assert!(rx.try_recv().unwrap().begin(connected).is_none());
    }

    #[tokio::test]
    async fn started_order_can_finish_after_the_queue_deadline() {
        let (tx, mut rx) = mpsc::channel::<QueuedRequest>(1);
        let connected = Instant::now();
        let (result, ()) = tokio::join!(dispatch(&tx, Some(Instant::now())), async {
            let (_, _, _, sender) = rx.recv().await.unwrap().begin(connected).unwrap();
            tokio::time::sleep(ENTRY_MAX_DELAY + Duration::from_millis(25)).await;
            sender.send(Value::Bool(true)).unwrap();
        });
        assert_eq!(result, Ok(Value::Bool(true)));
    }

    #[tokio::test]
    async fn unwritten_close_can_be_revoked_but_lost_ack_remains_unknown() {
        let (tx, mut rx) = mpsc::channel::<QueuedRequest>(1);
        let connected = Instant::now();
        let result = request(&tx, "close".into(), "{}".into(), Duration::ZERO, None).await;
        assert!(matches!(result, Err(Failure::NotSent(_))));
        assert!(rx.try_recv().unwrap().begin(connected).is_none());
        let (result, ()) = tokio::join!(dispatch(&tx, None), async {
            let (_, _, _, sender) = rx.recv().await.unwrap().begin(connected).unwrap();
            drop(sender);
        });
        assert!(matches!(result, Err(Failure::Unknown(_))));
    }

    #[test]
    fn caller_and_actor_cannot_both_claim_entry() {
        let a = WritePermit::new(Some(Instant::now()));
        let b = a.clone();
        assert!(a.claim(CANCELLED));
        assert!(!b.claim(STARTED));
        let a = WritePermit::new(Some(Instant::now()));
        let b = a.clone();
        assert!(a.claim(STARTED));
        assert!(!b.claim(CANCELLED));
    }
}
