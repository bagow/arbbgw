//! Passive, bounded book recording. This module has no order transport or exchange keys.
use crate::state::{DiagnosticL2Nomination, EngineContext, L2Snapshot};
use shared::SpreadRow;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;
use tokio_rusqlite::{params, Connection};

const MAX_SHADOW_WAL_BYTES: u64 = 512 * 1024 * 1024;

// At 100 ms per batch this absorbs a short disk stall without making
// discovery wait for SQLite. A sustained overload still sheds observations.
const QUEUE_BATCHES: usize = 12;
const RETAIN_ID_SPAN: i64 = 250_000;
static QUEUE_DROPS: AtomicU64 = AtomicU64::new(0);
static WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);
static BATCHES_WRITTEN: AtomicU64 = AtomicU64::new(0);
static MAX_QUEUED: AtomicU64 = AtomicU64::new(0);

/// Written counts committed batches. Failed includes checkpoint refusals and
/// write errors. Peak samples queue occupancy after sending a nonempty batch.
pub fn metrics() -> [(&'static str, u64); 4] {
    [
        (
            "shadow_written_batches_total",
            BATCHES_WRITTEN.load(Ordering::Relaxed),
        ),
        (
            "shadow_dropped_batches_total",
            QUEUE_DROPS.load(Ordering::Relaxed),
        ),
        (
            "shadow_failed_batches_total",
            WRITE_FAILURES.load(Ordering::Relaxed),
        ),
        (
            "shadow_peak_queued_batches",
            MAX_QUEUED.load(Ordering::Relaxed),
        ),
    ]
}

/// A drop counts one sampling attempt skipped because the queue was full
/// or closed. Its row count is unknown. Empty builds release their permit
/// without contributing to the peak, written, failed or dropped counters.
pub fn enqueue(tx: &mpsc::Sender<Vec<String>>, build: impl FnOnce() -> Vec<String>) {
    let Ok(permit) = tx.try_reserve() else {
        QUEUE_DROPS.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let rows = build();
    if !rows.is_empty() {
        permit.send(rows);
        MAX_QUEUED.fetch_max(
            (tx.max_capacity() - tx.capacity()) as u64,
            Ordering::Relaxed,
        );
    }
}

fn write_batch(
    db: &mut rusqlite::Connection,
    rows: Vec<String>,
    retain_span: i64,
) -> rusqlite::Result<()> {
    let tx = db.transaction()?;
    {
        let mut insert = tx.prepare_cached("INSERT INTO book_samples(snapshot) VALUES(?)")?;
        for row in rows {
            insert.execute(params![row])?;
        }
    }
    // Trim one batch at a time. Deleting thirty batches at once stalled
    // the writer long enough to lose entire 750 ms observation windows.
    tx.execute(
        "DELETE FROM book_samples WHERE id < (SELECT MAX(id) - ? FROM book_samples)",
        [retain_span],
    )?;
    tx.commit()
}

fn shadow_wal_requires_checkpoint(wal_bytes: u64) -> bool {
    wal_bytes > MAX_SHADOW_WAL_BYTES
}

fn write_failed(error: impl std::fmt::Display) {
    WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
    tracing::warn!("Shadow recording failed: {error}");
}

fn wal_ready(
    db: &rusqlite::Connection,
    wal_path: &std::path::Path,
    last_warning: &mut Option<std::time::Instant>,
) -> bool {
    let wal_bytes = std::fs::metadata(wal_path).map(|m| m.len()).unwrap_or(0);
    if !shadow_wal_requires_checkpoint(wal_bytes) {
        return true;
    }
    let checkpoint = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
    });
    match checkpoint {
        Ok((0, _, _)) => {
            tracing::info!("Shadow WAL checkpoint recovered recorder after {} bytes", wal_bytes);
            *last_warning = None;
            true
        }
        result => {
            if last_warning.is_none_or(|last| last.elapsed() >= std::time::Duration::from_secs(60)) {
                tracing::warn!(
                    "Shadow recording paused: WAL is {} bytes and checkpoint is busy ({:?})",
                    wal_bytes,
                    result
                );
                *last_warning = Some(std::time::Instant::now());
            }
            false
        }
    }
}

pub async fn start(path: std::path::PathBuf) -> anyhow::Result<mpsc::Sender<Vec<String>>> {
    let mut wal_name = path.as_os_str().to_os_string();
    wal_name.push("-wal");
    let wal_path = std::sync::Arc::new(std::path::PathBuf::from(wal_name));
    let db = Connection::open(path).await?;
    db.call(|c| {
        c.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;
          PRAGMA journal_size_limit=536870912;
          CREATE TABLE IF NOT EXISTS book_samples(id INTEGER PRIMARY KEY, snapshot TEXT NOT NULL);",
        )?;
        Ok(())
    })
    .await?;
    let (tx, mut rx) = mpsc::channel::<Vec<String>>(QUEUE_BATCHES);
    tokio::spawn(async move {
        let mut last_wal_warning: Option<std::time::Instant> = None;
        while let Some(rows) = rx.recv().await {
            // Metadata can block on a busy disk too. Keep it on the SQLite
            // thread in the same call as the checkpoint and batch write.
            let wal_path = wal_path.clone();
            match db
                .call(move |c| {
                    let mut warning = last_wal_warning;
                    if wal_ready(c, &wal_path, &mut warning) {
                        match write_batch(c, rows, RETAIN_ID_SPAN) {
                            Ok(()) => {
                                BATCHES_WRITTEN.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(e) => write_failed(e),
                        }
                    } else {
                        WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(warning)
                })
                .await
            {
                Ok(warning) => last_wal_warning = warning,
                Err(e) => write_failed(e),
            }
        }
    });
    Ok(tx)
}

const MAX_RECORDS: usize = 20;
const MAX_DIAGNOSTICS: usize = 2;
const MAX_FOLLOWUPS: usize = 4;
const FOLLOWUP_MS: i64 = 610_000;
const RELEASE_AFTER_GAP_MS: i64 = 5_000;

/// The two books can mark either direction of a previous trade. Keep only the
/// route identity, never an old discovery ticker, fee estimate or order book.
struct Followup {
    pair: String,
    exchange_a: String,
    exchange_b: String,
    key_a: String,
    key_b: String,
    started_ms: i64,
    expires_ms: i64,
    diagnostic: bool,
    last_covered_ms: i64,
    pending: bool,
}

impl Followup {
    fn new(row: &SpreadRow, now: i64) -> Self {
        Self {
            pair: row.pair.clone(),
            exchange_a: row.exchange_a.clone(),
            exchange_b: row.exchange_b.clone(),
            key_a: format!("{}:{}", row.exchange_a, row.pair),
            key_b: format!("{}:{}", row.exchange_b, row.pair),
            started_ms: now,
            expires_ms: now.saturating_add(FOLLOWUP_MS),
            diagnostic: false,
            last_covered_ms: now,
            pending: false,
        }
    }

    fn covers(&self, row: &SpreadRow) -> bool {
        self.pair == row.pair
            && ((self.exchange_a == row.exchange_a && self.exchange_b == row.exchange_b)
                || (self.exchange_a == row.exchange_b && self.exchange_b == row.exchange_a))
    }

    fn mark(&self, ctx: &EngineContext, now: i64) -> Option<String> {
        // Release each shard before touching another. These lookups never
        // change l2_wanted or issue a request to an exchange.
        let a = ctx.l2_books.get(&self.key_a)?.clone();
        let b = ctx.l2_books.get(&self.key_b)?.clone();
        encode_record(&RecordedMark {
            book_a: book_view(&a, now, ctx.l2_wanted.contains(&self.key_a)),
            book_b: book_view(&b, now, ctx.l2_wanted.contains(&self.key_b)),
            build_sha: option_env!("BUILD_SHA"),
            capture_reason: "outcome_followup",
            nomination_ms: self.started_ms,
            recorded_ms: now,
            spread: RecordedRoute {
                exchange_a: &self.exchange_a,
                exchange_b: &self.exchange_b,
                pair: &self.pair,
            },
        })
    }
}

fn same_route(a: &SpreadRow, b: &SpreadRow) -> bool {
    a.pair == b.pair
        && a.exchange_a == b.exchange_a
        && a.exchange_b == b.exchange_b
        && a.direction == b.direction
}

/// Owned by the 100 ms sampler. Each discovery or diagnostic record already
/// contains an exit mark.
#[derive(Default)]
pub struct Recorder {
    followups: Vec<Followup>,
}

impl Recorder {
    // Diagnostic entries can occur near the end of their nomination. Preserve
    // the original identifier while allowing an exit horizon after expiry.
    // Diagnostic routes get first refusal on the same four slots.
    fn retain_nominations(&mut self, nominations: &[DiagnosticL2Nomination], now: i64) {
        for nomination in nominations {
            if self.followups.iter().any(|w| w.covers(&nomination.row)) {
                continue;
            }
            if self.followups.len() == MAX_FOLLOWUPS {
                let replace = self
                    .followups
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| !nominations.iter().any(|n| w.covers(&n.row)))
                    .min_by_key(|(_, w)| (w.diagnostic, w.expires_ms))
                    .map(|(index, _)| index);
                let Some(index) = replace else { continue };
                self.followups.swap_remove(index);
            }
            self.followups.push(Followup::new(&nomination.row, now));
        }
    }

    pub fn capture(
        &mut self,
        spreads: &[SpreadRow],
        nominations: &[DiagnosticL2Nomination],
        ctx: &EngineContext,
        now: i64,
        default_fee_rate: f64,
    ) -> Vec<String> {
        let tracked = &nominations[..nominations.len().min(MAX_DIAGNOSTICS)];
        self.retain_nominations(tracked, now);
        self.followups.retain_mut(|watch| {
            if let Some(n) = tracked.iter().find(|n| watch.covers(&n.row)) {
                watch.started_ms = n.nominated_ms;
                watch.expires_ms = n.expires_ms.saturating_add(FOLLOWUP_MS);
                watch.diagnostic = true;
                // Begin the gap grace period when the diagnostic lane leaves,
                // independently of the timestamps in the actual books.
                watch.last_covered_ms = now;
                watch.pending = false;
                return true; // capture_diagnostics supplies this tick's books.
            }
            if now < watch.started_ms || now >= watch.expires_ms {
                return false;
            }
            let fresh =
                super::scanner::execution_books_are_fresh(ctx, &watch.key_a, &watch.key_b, now);
            if fresh {
                watch.last_covered_ms = now;
            }
            watch.pending = fresh;
            now.saturating_sub(watch.last_covered_ms) <= RELEASE_AFTER_GAP_MS
        });
        let mut reserved = self.followups.iter().filter(|w| w.pending).count();
        let mut records = Vec::with_capacity(MAX_RECORDS);
        // Prefer live demand to cached books that have outlived their subscription.
        let requested = |row: &&SpreadRow| {
            ctx.l2_wanted
                .contains(&format!("{}:{}", row.exchange_a, row.pair))
                || ctx
                    .l2_wanted
                    .contains(&format!("{}:{}", row.exchange_b, row.pair))
        };
        for row in spreads
            .iter()
            .filter(requested)
            .chain(spreads.iter().filter(|row| !requested(row)))
        {
            // The diagnostic record carries this exact live ticker and
            // the frozen nomination on a single copy of the books.
            if nominations.iter().any(|n| same_route(row, &n.row)) {
                continue;
            }
            let Some((record, interesting)) =
                capture_row(row, ctx, now, default_fee_rate, "discovery", None, None)
            else {
                continue;
            };
            records.push(record);
            if let Some(watch) = self.followups.iter_mut().find(|w| w.covers(row)) {
                // Both directions can be nominated on the same tick.
                if watch.pending {
                    watch.pending = false;
                    reserved -= 1;
                }
            } else if interesting && self.followups.len() < MAX_FOLLOWUPS {
                self.followups.push(Followup::new(row, now));
            }
            if records.len() + reserved >= MAX_RECORDS {
                break;
            }
        }
        records.extend(
            self.followups
                .iter()
                .filter(|w| w.pending)
                .filter_map(|w| w.mark(ctx, now)),
        );
        records
    }
}

// Serialize borrowed rows and levels straight to the SQLite payload. Keep
// the original top-level key order and retain explicit nulls for cache misses.
fn encode_record(record: &impl serde::Serialize) -> Option<String> {
    match serde_json::to_string(record) {
        Ok(line) => Some(line),
        Err(error) => {
            tracing::warn!("Failed to serialize shadow record: {error}");
            None
        }
    }
}

#[derive(serde::Serialize)]
struct RecordedMark<'a> {
    book_a: RecordedBook<'a>,
    book_b: RecordedBook<'a>,
    build_sha: Option<&'static str>,
    capture_reason: &'static str,
    nomination_ms: i64,
    recorded_ms: i64,
    spread: RecordedRoute<'a>,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct RecordedRoute<'a> {
    exchange_a: &'a str,
    exchange_b: &'a str,
    pair: &'a str,
}

#[derive(serde::Serialize)]
struct RecordedRow<'a> {
    book_a: RecordedBook<'a>,
    book_b: RecordedBook<'a>,
    build_sha: Option<&'static str>,
    capture_reason: &'a str,
    fee_a: f64,
    fee_a_updated_ms: Option<i64>,
    fee_b: f64,
    fee_b_updated_ms: Option<i64>,
    funding_a: Option<RecordedFunding>,
    funding_b: Option<RecordedFunding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_spread: Option<&'a SpreadRow>,
    nomination_ms: Option<i64>,
    recorded_ms: i64,
    spec_a: Option<RecordedSpec>,
    spec_b: Option<RecordedSpec>,
    spread: &'a SpreadRow,
}

#[derive(serde::Serialize)]
struct RecordedFunding {
    next_ts: i64,
    rate: f64,
}

#[derive(serde::Serialize)]
struct RecordedSpec {
    fetched_ms: i64,
    max_quantity: f64,
    min_notional: f64,
    min_quantity: f64,
    price_tick: f64,
    quantity_step: f64,
}

#[derive(serde::Serialize)]
struct RecordedBook<'a> {
    age_ms: i64,
    asks: &'a [(f64, f64)],
    bids: &'a [(f64, f64)],
    kucoin_pro: bool,
    received_ms: i64,
    requested: bool,
    updated_ms: i64,
}

fn book_view(book: &L2Snapshot, now: i64, requested: bool) -> RecordedBook<'_> {
    RecordedBook {
        kucoin_pro: book.kucoin_pro,
        updated_ms: book.oldest_source_ms(),
        received_ms: book.received_ms,
        age_ms: now.saturating_sub(book.oldest_source_ms()),
        bids: &book.bids,
        asks: &book.asks,
        requested,
    }
}

pub fn capture_diagnostics(
    nominations: &[DiagnosticL2Nomination],
    spreads: &[SpreadRow],
    ctx: &EngineContext,
    now: i64,
    default_fee_rate: f64,
) -> Vec<String> {
    nominations
        .iter()
        .filter_map(|nomination| {
            capture_row(
                &nomination.row,
                ctx,
                now,
                default_fee_rate,
                nomination.capture_reason,
                Some(nomination.nominated_ms),
                spreads.iter().find(|row| same_route(row, &nomination.row)),
            )
            .map(|(record, _)| record)
        })
        .take(MAX_DIAGNOSTICS)
        .collect()
}

fn capture_row(
    row: &SpreadRow,
    ctx: &EngineContext,
    now: i64,
    default_fee_rate: f64,
    capture_reason: &str,
    nomination_ms: Option<i64>,
    live_spread: Option<&SpreadRow>,
) -> Option<(String, bool)> {
    if ![&row.exchange_a, &row.exchange_b].iter().all(|exchange| {
        super::exchanges::get_connector(exchange)
            .map(|connector| connector.supports_managed_orders())
            .unwrap_or(false)
    }) {
        return None;
    }
    let key_a = format!("{}:{}", row.exchange_a, row.pair);
    let key_b = format!("{}:{}", row.exchange_b, row.pair);
    let a = ctx.l2_books.get(&key_a)?.clone();
    let b = ctx.l2_books.get(&key_b)?.clone();
    let spec = |key: &str| {
        ctx.specifications.get(key).map(|value| RecordedSpec {
            fetched_ms: value.fetched_ms,
            max_quantity: value.max_quantity,
            min_notional: value.min_notional,
            min_quantity: value.min_quantity,
            price_tick: value.price_tick,
            quantity_step: value.quantity_step,
        })
    };
    let funding = |exchange: &str| {
        super::funding_guard::cached_info(ctx, exchange, &row.pair).map(|info| RecordedFunding {
            next_ts: info.next_ts,
            rate: info.rate,
        })
    };
    let requested_a = ctx.l2_wanted.contains(&key_a);
    let requested_b = ctx.l2_wanted.contains(&key_b);
    let (fee_a, fee_a_updated_ms) =
        super::utils::exchange_fee_sample(&row.exchange_a, &row.pair, default_fee_rate, ctx, now);
    let (fee_b, fee_b_updated_ms) =
        super::utils::exchange_fee_sample(&row.exchange_b, &row.pair, default_fee_rate, ctx, now);
    // Sampling priority only. A positive spread on both the ticker and the
    // displayed top after estimated costs is no assertion of an eligible fill.
    let short_a = super::scanner_common::direction_starts_at(&row.direction, &row.exchange_a);
    let costs_at = |spread| {
        super::scanner_common::directional_ioc_break_even_pct(fee_a, fee_b, short_a, spread)
    };
    let interesting = capture_reason == "discovery"
        && requested_a
        && requested_b
        && row.spread > costs_at(row.spread) + row.structural_spread.max(0.0)
        && [a.oldest_source_ms(), a.received_ms, b.oldest_source_ms(), b.received_ms]
            .iter()
            .all(|&ts| super::utils::local_timestamp_is_fresh(now, ts, 750))
        && a.received_ms.abs_diff(b.received_ms)
            <= super::scanner::MAX_EXECUTION_BOOK_SKEW_MS as u64
        && {
            let (sell, buy) = if short_a {
                (a.bids.first(), b.asks.first())
            } else {
                (b.bids.first(), a.asks.first())
            };
            sell.zip(buy)
                .filter(|(_, ask)| ask.0 > 0.0)
                .is_some_and(|(bid, ask)| {
                    let spread = (bid.0 / ask.0 - 1.0) * 100.0;
                    spread > costs_at(spread)
                })
        };
    // Demand is the scanner's requested set, not a subscription acknowledgement.
    // A non-requested book can still be streamed by the bounded warm-retention lane.
    // Include age explicitly: stale observations are evidence, never executable quotes.
    let record = RecordedRow {
        recorded_ms: now,
        build_sha: option_env!("BUILD_SHA"),
        capture_reason,
        nomination_ms,
        spread: row,
        live_spread,
        funding_a: funding(&row.exchange_a),
        funding_b: funding(&row.exchange_b),
        book_a: book_view(&a, now, requested_a),
        book_b: book_view(&b, now, requested_b),
        spec_a: spec(&key_a),
        spec_b: spec(&key_b),
        fee_a,
        fee_b,
        fee_a_updated_ms,
        fee_b_updated_ms,
    };
    Some((encode_record(&record)?, interesting))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_small_batches_atomically_and_preserves_cursor_order() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE book_samples(id INTEGER PRIMARY KEY, snapshot TEXT NOT NULL UNIQUE);",
        )
        .unwrap();
        write_batch(&mut db, vec!["a".into(), "b".into()], 2).unwrap();
        write_batch(&mut db, vec!["c".into(), "d".into()], 2).unwrap();
        assert!(write_batch(&mut db, vec!["e".into(), "d".into()], 2).is_err());
        let snapshot = db.query_row(
            "SELECT group_concat(id || snapshot, ',') FROM (SELECT * FROM book_samples ORDER BY id)",
            [],
            |row| row.get::<_, String>(0),
        ).unwrap();
        assert_eq!(snapshot, "2b,3c,4d");
    }

    #[test]
    fn full_queue_skips_the_builder_and_preserves_earlier_batches() {
        let (tx, mut rx) = mpsc::channel(QUEUE_BATCHES);
        for i in 0..QUEUE_BATCHES {
            enqueue(&tx, || vec![i.to_string()]);
        }
        assert_eq!(tx.capacity(), 0);
        let before = QUEUE_DROPS.load(Ordering::Relaxed);
        enqueue(&tx, || panic!("a full queue must skip capture"));
        assert!(QUEUE_DROPS.load(Ordering::Relaxed) > before);
        for i in 0..QUEUE_BATCHES {
            assert_eq!(rx.try_recv().unwrap(), vec![i.to_string()]);
        }
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn closed_queue_skips_the_builder() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let before = QUEUE_DROPS.load(Ordering::Relaxed);
        enqueue(&tx, || panic!("a closed queue must skip capture"));
        assert!(QUEUE_DROPS.load(Ordering::Relaxed) > before);
    }

    #[test]
    fn builder_runs_with_a_permit_and_empty_capture_releases_it() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut calls = 0;
        enqueue(&tx, || {
            assert_eq!(tx.capacity(), 0);
            calls += 1;
            Vec::new()
        });
        assert_eq!(calls, 1);
        assert_eq!(tx.capacity(), 1);
        assert!(rx.try_recv().is_err());
        enqueue(&tx, || {
            assert_eq!(tx.capacity(), 0);
            calls += 1;
            vec!["next".to_string()]
        });
        assert_eq!(calls, 2);
        assert_eq!(rx.try_recv().unwrap(), vec!["next".to_string()]);
    }

    fn row() -> SpreadRow {
        SpreadRow {
            pair: "ZROUSDT".to_string(),
            exchange_a: "kucoin".to_string(),
            exchange_b: "binance".to_string(),
            price_a: 1.0,
            price_b: 1.01,
            bid_a: 0.999,
            ask_a: 1.0,
            bid_b: 1.01,
            ask_b: 1.011,
            bid_size_a_usd: 50.0,
            ask_size_a_usd: 50.0,
            bid_size_b_usd: 50.0,
            ask_size_b_usd: 50.0,
            source_ms_a: 1_000,
            source_ms_b: 1_010,
            vol_a: 1_000_000.0,
            vol_b: 2_000_000.0,
            funding_a: 0.0,
            funding_b: 0.0,
            structural_spread: 0.05,
            structural_max: 1.0,
            structural_min: -1.0,
            spread: 0.8,
            direction: "binance>kucoin".to_string(),
            has_structural_spread: false,
            structural_verified: true,
            spread_sigma_pct: 0.1,
        }
    }

    fn install_books(ctx: &EngineContext, pair: &str, now: i64) {
        for (venue, bid) in [("kucoin", 0.999), ("binance", 1.01)] {
            ctx.l2_books.insert(
                format!("{venue}:{pair}"),
                L2Snapshot {
                    kucoin_pro: false,
                    kucoin_pro_sequence: 0,
                    bids: vec![(bid, 10.0)],
                    asks: vec![(bid + 0.001, 10.0)],
                    updated_ms: now - 7,
                    received_ms: now - 3,
                    ..Default::default()
                },
            );
        }
    }

    fn requested_pair(ctx: &EngineContext, pair: &str) -> SpreadRow {
        install_books(ctx, pair, 1_010);
        for venue in ["kucoin", "binance"] {
            ctx.l2_wanted.insert(format!("{venue}:{pair}"));
        }
        let mut candidate = row();
        candidate.pair = pair.into();
        candidate
    }

    #[test]
    fn direct_serialization_preserves_followup_and_capture_schemas() {
        use serde_json::{json, Value};

        let ctx = EngineContext::default();
        let candidate = requested_pair(&ctx, "TESTUSDT");
        let a = "kucoin:TESTUSDT";
        let b = "binance:TESTUSDT";
        ctx.l2_wanted.remove(b);
        ctx.l2_books.get_mut(a).unwrap().kucoin_pro = true;
        ctx.l2_books.get_mut(b).unwrap().transaction_ms = 999;
        let book_a = json!({
            "age_ms":7, "asks":[[1.0,10.0]], "bids":[[0.999,10.0]], "kucoin_pro":true,
            "received_ms":1007, "requested":true, "updated_ms":1003
        });
        let book_b = json!({
            "age_ms":11, "asks":[[1.01 + 0.001,10.0]], "bids":[[1.01,10.0]], "kucoin_pro":false,
            "received_ms":1007, "requested":false, "updated_ms":999
        });
        // Compare parsed payloads: SpreadRow writes fields in declaration order.
        let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();
        let mark = Followup::new(&candidate, 1_000).mark(&ctx, 1_010).unwrap();
        let expected = json!({
            "recorded_ms":1010, "build_sha":option_env!("BUILD_SHA"),
            "capture_reason":"outcome_followup", "nomination_ms":1000,
            "spread":{"exchangeA":"kucoin", "exchangeB":"binance", "pair":"TESTUSDT"},
            "book_a":book_a, "book_b":book_b
        });
        assert_eq!(parse(&mark), parse(&expected.to_string()));

        let stamp = super::super::utils::now_ms();
        let next_ts = stamp + 300_000;
        ctx.funding_rates.insert(
            a.into(),
            crate::state::FundingInfo { rate: -0.001, next_ts, fetched_at: stamp },
        );
        ctx.specifications.insert(
            b.into(),
            super::super::specification::Specification {
                fetched_ms: 990,
                quantity_step: 0.1,
                price_tick: 0.001,
                min_quantity: 1.0,
                max_quantity: 500.0,
                min_notional: 5.0,
            },
        );
        ctx.seed_fee_quote(a.into(), 0.0004, 1_009);
        // A fee requested after this sample cannot authenticate its fallback.
        ctx.seed_fee_quote(b.into(), 0.0001, 1_011);
        let mut current = candidate.clone();
        current.spread = 1.23;
        for (reason, nominated, live) in [
            ("discovery", None, None),
            ("unstable_l1_nomination", Some(1_000), None),
            ("unstable_l1_nomination", Some(1_000), Some(&current)),
        ] {
            let (line, _) =
                capture_row(&candidate, &ctx, 1_010, 0.0005, reason, nominated, live).unwrap();
            let mut expected = json!({
                "recorded_ms":1010, "build_sha":option_env!("BUILD_SHA"),
                "capture_reason":reason, "nomination_ms":nominated, "spread":candidate,
                "book_a":book_a, "book_b":book_b,
                "fee_a":0.0004, "fee_b":0.0005, "fee_a_updated_ms":1009, "fee_b_updated_ms":null,
                "funding_a":{"rate":-0.001, "next_ts":next_ts}, "funding_b":null,
                "spec_a":null, "spec_b":{"fetched_ms":990, "quantity_step":0.1, "price_tick":0.001,
                    "min_quantity":1.0, "max_quantity":500.0, "min_notional":5.0}
            });
            if let Some(row) = live {
                expected["live_spread"] = json!(row);
            }
            assert_eq!(parse(&line), parse(&expected.to_string()));
            assert_eq!(line.len(), expected.to_string().len());
        }
    }

    #[test]
    fn followup_reprices_the_short_venue_at_the_displayed_top() {
        let ctx = EngineContext::default();
        let mut candidate = requested_pair(&ctx, "TESTUSDT");
        let interesting = |row: &SpreadRow| {
            capture_row(row, &ctx, 1_010, 0.0005, "discovery", None, None).unwrap().1
        };
        candidate.spread = 0.3501;
        // The ticker clears the old 0.30% fee/slip estimate plus 0.05% EMA.
        assert!(!interesting(&candidate));
        candidate.spread = 0.8;
        let set_bid = |price| {
            ctx.l2_books.get_mut("binance:TESTUSDT").unwrap().bids[0].0 = price;
        };
        // At the displayed top, costs are about 0.3003%. Reusing the ticker
        // estimate of 0.3008% would incorrectly discard the second case.
        set_bid(1.003002);
        assert!(!interesting(&candidate));
        set_bid(1.003004);
        assert!(interesting(&candidate));
    }

    #[test]
    fn nomination_carries_only_the_matching_live_route_on_one_pair_of_books() {
        let ctx = EngineContext::default();
        let cached = row();
        install_books(&ctx, &cached.pair, 1_010);
        let candidate = requested_pair(&ctx, "TESTUSDT");
        let mut reverse = candidate.clone();
        reverse.direction = "kucoin>binance".into();
        let mut swapped = candidate.clone();
        std::mem::swap(&mut swapped.exchange_a, &mut swapped.exchange_b);
        let nominations = [DiagnosticL2Nomination {
            row: candidate.clone(),
            capture_reason: "unstable_l1_nomination",
            nominated_ms: 1_000,
            expires_ms: 16_000,
        }];
        let mut current = candidate.clone();
        current.spread = 1.21;
        let rows = [cached, current, reverse, swapped];
        let mut records = Recorder::default().capture(&rows, &nominations, &ctx, 1_010, 0.0005);
        assert_eq!(records.len(), 3);
        records.extend(capture_diagnostics(&nominations, &rows, &ctx, 1_010, 0.0005));
        let parsed: Vec<serde_json::Value> = records.iter()
            .map(|s| serde_json::from_str(s).unwrap()).collect();
        assert_eq!(parsed.len(), 4);
        assert_eq!(parsed[0]["spread"]["direction"], "kucoin>binance");
        assert_eq!(parsed[1]["spread"]["exchangeA"], "binance");
        assert_eq!(parsed[2]["spread"]["pair"], "ZROUSDT");
        assert_eq!(parsed[3]["capture_reason"], "unstable_l1_nomination");
        assert_eq!(parsed[3]["spread"]["direction"], "binance>kucoin");
        assert_eq!(parsed[3]["spread"]["spread"], candidate.spread);
        assert_eq!(parsed[3]["live_spread"]["spread"], 1.21);
        assert_eq!(parsed[3]["nomination_ms"], 1_000);
        assert!(parsed[..3].iter().all(|record| record.get("live_spread").is_none()));

        // Neither the reverse direction nor the swapped venue order may
        // supply the current ticker after the exact route disappears.
        let next = capture_diagnostics(&nominations, &rows[2..], &ctx, 1_110, 0.0005);
        let retained: serde_json::Value = serde_json::from_str(&next[0]).unwrap();
        assert!(retained.get("live_spread").is_none());
        assert_eq!(retained["spread"], parsed[3]["spread"]);
    }

    #[test]
    fn followup_uses_new_books_without_subscribing_or_replaying_a_ticker() {
        let ctx = EngineContext::default();
        let candidate = requested_pair(&ctx, "TESTUSDT");
        let mut recorder = Recorder::default();
        let initial = recorder.capture(&[candidate], &[], &ctx, 1_010, 0.0005);
        assert_eq!(initial.len(), 1);
        ctx.l2_wanted.clear();
        install_books(&ctx, "TESTUSDT", 1_210);
        let marks = recorder.capture(&[], &[], &ctx, 1_215, 0.0005);
        assert_eq!(marks.len(), 1);
        let mark: serde_json::Value = serde_json::from_str(&marks[0]).unwrap();
        assert_eq!(mark["capture_reason"], "outcome_followup");
        assert_eq!(mark["nomination_ms"], 1_010);
        assert_eq!(mark["recorded_ms"], 1_215);
        assert_eq!(
            mark["spread"],
            serde_json::json!({
                "pair": "TESTUSDT", "exchangeA": "kucoin", "exchangeB": "binance"
            })
        );
        assert_eq!(mark["book_a"]["updated_ms"], 1_203);
        assert_eq!(mark["book_b"]["received_ms"], 1_207);
        assert_eq!(mark["book_a"]["age_ms"], 12);
        assert_eq!(mark["book_a"]["requested"], false);
        assert!(ctx.l2_wanted.is_empty());
    }

    #[test]
    fn discovery_covers_both_directions_without_renewing_a_watch() {
        let ctx = EngineContext::default();
        let candidate = requested_pair(&ctx, "TESTUSDT");
        let mut recorder = Recorder::default();
        recorder.capture(&[candidate.clone()], &[], &ctx, 1_010, 0.0005);
        let mut reverse = candidate.clone();
        reverse.direction = "kucoin>binance".into();
        let tick = recorder.capture(&[reverse, candidate], &[], &ctx, 1_110, 0.0005);
        assert_eq!(tick.len(), 2);
        assert!(tick
            .iter()
            .all(|record| !record.contains("outcome_followup")));
        assert_eq!(recorder.followups.len(), 1);
        assert_eq!(recorder.followups[0].started_ms, 1_010);
        install_books(&ctx, "TESTUSDT", 1_010 + FOLLOWUP_MS);
        assert!(recorder
            .capture(&[], &[], &ctx, 1_010 + FOLLOWUP_MS, 0.0005)
            .is_empty());
        assert!(recorder.followups.is_empty());
    }

    #[test]
    fn expired_diagnostic_keeps_its_nomination_id_and_books_after_a_full_horizon() {
        let ctx = EngineContext::default();
        let mut recorder = Recorder::default();
        let rows: Vec<_> = (0..MAX_FOLLOWUPS)
            .map(|i| requested_pair(&ctx, &format!("TEST{i}USDT")))
            .collect();
        recorder.capture(&rows, &[], &ctx, 1_010, 0.0005);
        assert_eq!(recorder.followups.len(), MAX_FOLLOWUPS);

        let expiry = 1_000 + FOLLOWUP_MS;
        let nomination = DiagnosticL2Nomination {
            row: row(),
            capture_reason: "unstable_l1_nomination",
            nominated_ms: 1_000,
            expires_ms: expiry,
        };
        install_books(&ctx, "ZROUSDT", expiry - 100);
        assert!(recorder
            .capture(&[], &[nomination], &ctx, expiry - 100, 0.0005)
            .is_empty());
        ctx.l2_books.remove("binance:ZROUSDT");
        assert!(recorder.capture(&[], &[], &ctx, expiry, 0.0005).is_empty());
        install_books(&ctx, "ZROUSDT", expiry + 100);
        let marks = recorder.capture(&[], &[], &ctx, expiry + 100, 0.0005);
        assert_eq!(marks.len(), 1);
        let mark: serde_json::Value = serde_json::from_str(&marks[0]).unwrap();
        assert_eq!(mark["capture_reason"], "outcome_followup");
        assert_eq!(mark["nomination_ms"], 1_000);
        assert_eq!(mark["spread"]["pair"], "ZROUSDT");
        assert_eq!(mark["book_a"]["updated_ms"], expiry + 93);
        assert!(mark["spread"].get("spread").is_none());
        install_books(&ctx, "ZROUSDT", expiry + FOLLOWUP_MS);
        assert!(recorder
            .capture(&[], &[], &ctx, expiry + FOLLOWUP_MS, 0.0005)
            .is_empty());
    }

    #[test]
    fn full_batch_reserves_at_most_four_marks_even_when_rank_collapses() {
        let ctx = EngineContext::default();
        let mut recorder = Recorder::default();
        let rows: Vec<_> = (0..25)
            .map(|i| requested_pair(&ctx, &format!("TEST{i}USDT")))
            .collect();
        let first = recorder.capture(&rows, &[], &ctx, 1_010, 0.0005);
        assert_eq!(first.len(), MAX_RECORDS);
        assert_eq!(recorder.followups.len(), MAX_FOLLOWUPS);
        let next = recorder.capture(&rows[MAX_FOLLOWUPS..], &[], &ctx, 1_110, 0.0005);
        assert_eq!(next.len(), MAX_RECORDS);
        assert_eq!(
            next.iter()
                .filter(|s| s.contains("outcome_followup"))
                .count(),
            MAX_FOLLOWUPS
        );
        let restored = recorder.capture(&rows, &[], &ctx, 1_210, 0.0005);
        assert_eq!(restored.len(), MAX_RECORDS);
        assert!(restored.iter().all(|s| !s.contains("outcome_followup")));
    }

    #[test]
    fn stale_books_neither_create_nor_permanently_occupy_followup_slots() {
        let ctx = EngineContext::default();
        let mut recorder = Recorder::default();
        let candidate = requested_pair(&ctx, "TESTUSDT");
        recorder.capture(&[candidate.clone()], &[], &ctx, 2_010, 0.0005);
        assert!(recorder.followups.is_empty());
        install_books(&ctx, "TESTUSDT", 2_110);
        recorder.capture(&[candidate], &[], &ctx, 2_110, 0.0005);
        assert_eq!(recorder.followups.len(), 1);
        assert!(recorder.capture(&[], &[], &ctx, 3_110, 0.0005).is_empty());
        assert!(recorder.capture(&[], &[], &ctx, 7_111, 0.0005).is_empty());
        assert!(recorder.followups.is_empty());
    }

    #[test]
    fn oversized_shadow_wal_pauses_before_disk_exhaustion() {
        assert!(!shadow_wal_requires_checkpoint(MAX_SHADOW_WAL_BYTES));
        assert!(shadow_wal_requires_checkpoint(MAX_SHADOW_WAL_BYTES + 1));
    }

    #[test]
    fn retained_diagnostic_row_records_books_after_discovery_disappears() {
        let ctx = EngineContext::default();
        for exchange in ["kucoin", "binance"] {
            ctx.l2_books.insert(
                format!("{exchange}:ZROUSDT"),
                L2Snapshot {
                    kucoin_pro: exchange == "kucoin",
                    kucoin_pro_sequence: if exchange == "kucoin" { 1 } else { 0 },
                    bids: vec![(1.0, 10.0)],
                    asks: vec![(1.001, 10.0)],
                    updated_ms: 1_005,
                    received_ms: 1_008,
                    ..Default::default()
                },
            );
        }
        let records = capture_diagnostics(
            &[DiagnosticL2Nomination {
                row: row(),
                capture_reason: "unstable_l1_nomination",
                nominated_ms: 1_000,
                expires_ms: 16_000,
            }],
            &[],
            &ctx,
            1_010,
            0.0005,
        );
        assert_eq!(records.len(), 1);
        let record: serde_json::Value = serde_json::from_str(&records[0]).unwrap();
        assert_eq!(record["capture_reason"], "unstable_l1_nomination");
        assert_eq!(record["nomination_ms"], 1_000);
        assert_eq!(record["book_a"]["kucoin_pro"], true);
        assert_eq!(record["book_b"]["kucoin_pro"], false);
        assert_eq!(record["book_a"]["age_ms"], 5);
        assert_eq!(record["book_b"]["age_ms"], 5);
        assert_eq!(record["book_a"]["received_ms"], 1_008);
        assert_eq!(record["book_b"]["received_ms"], 1_008);
        assert!(record["funding_a"].is_null() && record["funding_b"].is_null());
        assert_eq!(record["book_a"]["requested"], false);
        assert_eq!(record["book_b"]["requested"], false);
    }

    #[test]
    fn requested_route_is_not_crowded_out_by_twenty_cached_routes() {
        let ctx = EngineContext::default();
        let rows: Vec<_> = (0..21)
            .map(|index| {
                let mut row = row();
                row.pair = format!("SHADOW{index}USDT");
                for exchange in ["kucoin", "binance"] {
                    ctx.l2_books.insert(
                        format!("{exchange}:{}", row.pair),
                        L2Snapshot {
                            kucoin_pro: false,
                            kucoin_pro_sequence: 0,
                            bids: vec![(1.0, 10.0)],
                            asks: vec![(1.001, 10.0)],
                            updated_ms: 1_005,
                            received_ms: 1_008,
                            ..Default::default()
                        },
                    );
                }
                row
            })
            .collect();
        // Even a partially requested route is important diagnostic evidence.
        ctx.l2_wanted.insert("kucoin:SHADOW20USDT".to_string());
        let records = Recorder::default().capture(&rows, &[], &ctx, 1_010, 0.0005);
        assert_eq!(records.len(), 20);
        let record: serde_json::Value = serde_json::from_str(&records[0]).unwrap();
        assert_eq!(record["spread"]["pair"], "SHADOW20USDT");
        assert_eq!(record["book_a"]["requested"], true);
        assert_eq!(record["book_b"]["requested"], false);

        ctx.l2_wanted.insert("binance:SHADOW20USDT".to_string());
        let records = Recorder::default().capture(&rows, &[], &ctx, 1_010, 0.0005);
        let record: serde_json::Value = serde_json::from_str(&records[0]).unwrap();
        assert_eq!(record["book_a"]["requested"], true);
        assert_eq!(record["book_b"]["requested"], true);
    }
}
