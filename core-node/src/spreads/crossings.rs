//! A candle close cannot refute a direction change between closes. Retain
//! only vetoes across restarts. A cached row never seeds a price, grants
//! history coverage or verifies a symbol.
use super::{EmaEntry, STRUCTURAL_EMA, STRUCTURAL_WINDOW_SECS};
use crate::engine::utils::now_ms;
use dashmap::DashMap;
use rusqlite::OptionalExtension;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::HashMap, sync::OnceLock, time::Duration};
use tokio::sync::oneshot;
use tokio_rusqlite::Connection;

const KEY: &str = "ema_crossings_v1";
const WINDOW_MS: i64 = (STRUCTURAL_WINDOW_SECS * 1000.0) as i64;
type Crossings = HashMap<String, [i64; 2]>;
static RESTORED: OnceLock<Crossings> = OnceLock::new();
static PENDING: AtomicBool = AtomicBool::new(false);

pub(super) fn ready() -> bool {
    !PENDING.load(Ordering::Acquire)
}

fn restored(key: &str) -> [i64; 2] {
    RESTORED.get().and_then(|rows| rows.get(key)).copied().unwrap_or_default()
}

fn both_vetoed_through(prior: [i64; 2], live: [i64; 2], now: i64) -> Option<i64> {
    let first = prior[0].max(live[0]).min(prior[1].max(live[1]));
    let last = first.saturating_add(WINDOW_MS);
    (first > 0 && now <= last).then_some(last)
}

/// Only two actual vetoes lower public priority. A shorter observation
/// window can delay a recovery, but cannot create or prolong a veto.
fn public_deadline(prior: [i64; 2], entry: Option<&EmaEntry>, now: i64) -> Option<i64> {
    let live = entry.map(EmaEntry::crossings).unwrap_or_default();
    let last = both_vetoed_through(prior, live, now)?;
    let Some(since) = entry.map(|e| e.observed_since).filter(|t| t.is_finite() && *t > 0.0)
    else { return Some(i64::MAX) };
    Some(last.max(((since * 1000.0).ceil() as i64).saturating_add(WINDOW_MS)))
}

/// Estimate from a single snapshot, for public depth ranking only.
pub(crate) fn public_blocked_through(key: &str, now: i64) -> Option<i64> {
    let live = STRUCTURAL_EMA.get().and_then(|rows| rows.get(key));
    public_deadline(restored(key), live.as_deref(), now)
}

/// History and public depth ranking only. Missing evidence never verifies a direction.
pub(crate) fn both_directions_blocked(key: &str, now: i64) -> bool {
    public_blocked_through(key, now).is_some()
}

impl EmaEntry {
    fn crossings(&self) -> [i64; 2] {
        [self.premium_12, self.premium_21]
            .map(|p| (p.last_nonpositive.unwrap_or_default() * 1000.0).ceil() as i64)
    }

    fn keep_crossings(mut self, previous: [i64; 2]) -> Self {
        for (premium, stamp) in [&mut self.premium_12, &mut self.premium_21]
            .into_iter()
            .zip(previous)
        {
            let at = stamp as f64 / 1000.0;
            if stamp > 0 && at > premium.last_nonpositive.unwrap_or_default() {
                premium.last_nonpositive = Some(at);
            }
        }
        self
    }

    pub(super) fn restart(self, key: &str) -> Self {
        self.keep_crossings(restored(key))
    }

    pub(super) fn after_gap(self, previous: Self) -> Self {
        self.keep_crossings(previous.crossings())
    }
}

fn prune(rows: &mut Crossings, now: i64) {
    rows.retain(|_, stamps| {
        for t in stamps.iter_mut() {
            if *t <= 0 || now.saturating_sub(*t) > WINDOW_MS {
                *t = 0;
            } else {
                // A clock rollback or a corrupt future timestamp must not
                // create a permanent veto. Preserve a full window from now.
                *t = (*t).min(now.saturating_add(1));
            }
        }
        *stamps != [0, 0]
    });
}

async fn read(db: &Connection, now: i64) -> anyhow::Result<Crossings> {
    let value: Option<String> = db
        .call(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT value FROM server_cache WHERE key=? AND expires_at>=?",
                    rusqlite::params![KEY, now],
                    |r| r.get(0),
                )
                .optional()?)
        })
        .await?;
    let mut rows: Crossings = match value {
        Some(data) => serde_json::from_str(&data)?,
        None => Crossings::default(),
    };
    prune(&mut rows, now);
    Ok(rows)
}

async fn save(db: &Connection, rows: &Crossings, now: i64) -> anyhow::Result<()> {
    let data = serde_json::to_string(rows)?;
    db.call(move |conn| {
        conn.execute(
            "INSERT INTO server_cache(key,value,expires_at) VALUES(?,?,?)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at=excluded.expires_at",
            rusqlite::params![KEY, data, now.saturating_add(WINDOW_MS)],
        )?;
        Ok(())
    })
    .await?;
    Ok(())
}

pub(crate) struct Checkpointer {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<anyhow::Result<usize>>,
}

impl Checkpointer {
    pub(crate) async fn finish(self) -> anyhow::Result<usize> {
        let _ = self.stop.send(());
        self.task.await?
    }
}

// Keep one writer for periodic and final checkpoints. Even if shutdown
// arrives during a write, the last snapshot always includes newer ticks.
async fn checkpoint_loop(
    db: &Connection,
    mut rows: Crossings,
    live: &OnceLock<DashMap<String, EmaEntry>>,
    mut stop: oneshot::Receiver<()>,
) -> anyhow::Result<usize> {
    loop {
        let finishing = tokio::select! {
            biased;
            _ = &mut stop => true,
            _ = tokio::time::sleep(Duration::from_secs(5)) => false,
        };
        if let Some(entries) = live.get() {
            for entry in entries.iter() {
                let latest = entry.crossings();
                let retained = rows.entry(entry.key().clone()).or_default();
                for (stamp, new) in retained.iter_mut().zip(latest) {
                    *stamp = (*stamp).max(new);
                }
            }
        } else if !finishing {
            continue;
        }
        let now = now_ms();
        prune(&mut rows, now);
        let result = save(db, &rows, now).await;
        if finishing {
            return result.map(|()| rows.len());
        }
        if let Err(error) = result {
            tracing::warn!("Failed to checkpoint EMA direction changes: {error}");
        }
    }
}

pub(crate) fn start(db: Connection) -> Checkpointer {
    // Restore in the background. A read failure must never prevent exit
    // supervision or let a new EMA position bypass an unknown direction.
    PENDING.store(true, Ordering::Release);
    let (stop, mut shutdown) = oneshot::channel();
    let task = tokio::spawn(async move {
        let rows = loop {
            match read(&db, now_ms()).await {
                Ok(data) => break data,
                Err(error) => {
                    tracing::error!("EMA entries waiting for direction history: {error}");
                    // Never overwrite unread evidence with just the live rows.
                    tokio::select! {
                        _ = &mut shutdown => return Err(error),
                        _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    }
                }
            }
        };
        let persisted = RESTORED.get_or_init(|| rows.clone());
        // A live symbol can arrive while a database read is being retried.
        // Set RESTORED first so later inserts pick up this same evidence.
        if let Some(entries) = STRUCTURAL_EMA.get() {
            for (key, &prior) in persisted {
                if let Some(mut slot) = entries.get_mut(key) {
                    *slot = slot.keep_crossings(prior);
                }
            }
        }
        tracing::info!("Restored EMA direction changes for {} routes", rows.len());
        PENDING.store(false, Ordering::Release);
        // Keep routes not yet loaded in this process, even if it restarts
        // again during warmup. No SQLite work runs in the market data loop.
        checkpoint_loop(&db, rows, &STRUCTURAL_EMA, shutdown).await
    });
    Checkpointer { stop, task }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn final_checkpoint_includes_late_ticks_and_retains_unloaded_routes() {
        let db = Connection::open_in_memory().await.unwrap();
        db.call(|conn| {
            conn.execute_batch(
                "CREATE TABLE server_cache(key TEXT PRIMARY KEY, value TEXT, expires_at INTEGER)",
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let now = now_ms();
        let key = "ONE|binance|kucoin";
        let cold = "TWO|binance|kucoin";
        let rows = Crossings::from([
            (key.to_owned(), [0, now - 2_000]),
            (cold.to_owned(), [now - 3_000, 0]),
        ]);
        save(&db, &rows, now).await.unwrap();
        let live = OnceLock::new();
        let tick = EmaEntry::new((now - 5) as f64 / 1000.0, -0.02, 0.02);
        live.get_or_init(DashMap::new).insert(key.to_owned(), tick);
        let (stop, rx) = oneshot::channel();
        stop.send(()).unwrap();
        let count = tokio::time::timeout(
            Duration::from_secs(2),
            checkpoint_loop(&db, rows, &live, rx),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(count, 2);
        let saved = read(&db, now_ms()).await.unwrap();
        assert_eq!(saved[key], [tick.crossings()[0], now - 2_000]);
        assert_eq!(saved[cold], [now - 3_000, 0]);
    }

    #[tokio::test]
    async fn final_checkpoint_reports_a_failed_write_even_before_the_first_tick() {
        let db = Connection::open_in_memory().await.unwrap();
        let (stop, rx) = oneshot::channel();
        stop.send(()).unwrap();
        assert!(checkpoint_loop(&db, Crossings::new(), &OnceLock::new(), rx).await.is_err());
    }

    #[tokio::test]
    async fn intrabar_crossing_survives_restart_without_seeding_history() {
        let db = Connection::open_in_memory().await.unwrap();
        db.call(|conn| {
            conn.execute_batch(
                "CREATE TABLE server_cache(key TEXT PRIMARY KEY, value TEXT, expires_at INTEGER)",
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let now = 1_797_669_919_639;
        assert!(read(&db, now).await.unwrap().is_empty());
        let key = "TRUSTUSDT|binance|kucoin";
        let reversed = EmaEntry::new(1_797_628_097.939, -0.097095, 0.09719);
        let rows = Crossings::from([(key.to_owned(), reversed.crossings())]);
        save(&db, &rows, now).await.unwrap();
        let saved = read(&db, now).await.unwrap();
        let t = now as f64 / 1000.0;
        let history = EmaEntry::new(t - 86_400.0, 0.18, -0.18);
        assert!(history.premium_12.persistent(history.observed_since, t));
        let guarded = history.keep_crossings(saved[key]);
        assert!(!guarded.premium_12.persistent(guarded.observed_since, t));
        assert_eq!(guarded.observed_since, history.observed_since);
        assert_eq!(guarded.premium_12.ema, history.premium_12.ema);
        assert_eq!(
            guarded.premium_21.last_nonpositive,
            history.premium_21.last_nonpositive
        );
        let cold = EmaEntry::new(t, 0.18, -0.18).keep_crossings(saved[key]);
        assert_eq!(cold.observed_since, t);
        assert!(!cold.premium_12.persistent(cold.observed_since, t));
        assert!(read(&db, now + WINDOW_MS + 1).await.unwrap().is_empty());
    }

    #[test]
    fn scheduling_needs_two_unexpired_vetoes_from_either_source() {
        let now = WINDOW_MS + 1_000;
        let both_vetoed = |prior, live, at| both_vetoed_through(prior, live, at).is_some();
        assert!(!both_vetoed([0, 0], [0, 0], now));
        assert!(!both_vetoed([now, 0], [now, 0], now));
        assert!(both_vetoed([1_000, now], [0, 0], now));
        assert!(!both_vetoed([1_000, now], [0, 0], now + 1));
        assert!(both_vetoed([1_000, 0], [0, now], now));
        assert!(both_vetoed([999, 0], [now, now], now));
    }

    #[test]
    fn public_deadline_accounts_for_the_live_coverage_and_never_extends_a_veto() {
        let now = WINDOW_MS + 1_000;
        let mut entry = EmaEntry::new(1.0, 0.2, -0.2);
        let prior = [1_000, now];
        assert_eq!(public_deadline(prior, None, now), Some(i64::MAX));
        assert_eq!(public_deadline(prior, Some(&entry), now), Some(now));
        entry.observed_since = 80.0;
        assert_eq!(public_deadline(prior, Some(&entry), now), Some(WINDOW_MS + 80_000));
        assert_eq!(public_deadline(prior, Some(&entry), now + 1), None);
        assert_eq!(public_deadline([0, now], Some(&entry), now), None);
        assert_eq!(both_vetoed_through([999, now], [2_000, 1_000], now), Some(now + 1_000));
        assert_eq!(both_vetoed_through([i64::MAX; 2], [0; 2], now), Some(i64::MAX));
    }

    #[test]
    fn a_bad_future_stamp_cannot_outlive_a_full_new_window() {
        let mut rows = Crossings::from([("pair".to_owned(), [i64::MAX, 1_001])]);
        prune(&mut rows, 1_000);
        assert_eq!(rows["pair"], [1_001, 1_001]);
        prune(&mut rows, 1_002 + WINDOW_MS);
        assert!(rows.is_empty());
    }

    #[test]
    fn refresh_preserves_latest_evidence_per_side_and_expires_at_strict_boundary() {
        let mut old = EmaEntry::new(10_000.0, -0.5, 0.5);
        old.observe(11_000.0, 0.5, -0.5, 86_400.0);
        let reset = EmaEntry::new(19_000.0, -0.4, 0.4).after_gap(old);
        assert_eq!(reset.crossings(), [19_000_000, 11_000_000]);
        let mut rows = Crossings::from([("pair".to_owned(), reset.crossings())]);
        prune(&mut rows, 11_000_000 + WINDOW_MS);
        assert_eq!(rows["pair"], reset.crossings());
        prune(&mut rows, 11_000_001 + WINDOW_MS);
        assert_eq!(rows["pair"], [19_000_000, 0]);
        prune(&mut rows, 19_000_001 + WINDOW_MS);
        assert!(rows.is_empty());
    }
}
