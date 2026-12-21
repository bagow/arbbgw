//! core-node shared state
//!
//! `PriceMap`  — живая память: exchange → symbol → TickerData, обновляется WebSocket-хендлерами
//! `UpdateSignal` — `Notify` который WS-хендлер вызывает после каждого обновления
//!
//! Движок читает PriceMap без блокировок (DashMap = concurrent RwLock per shard)
//! и ждёт `signal.notified()` вместо polling — нулевой overhead в idle.

use dashmap::{DashMap, DashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Notify;

// Re-export canonical types from shared crate —
// single source of truth, no local duplicates.
pub use shared::TickerData;

/// exchange_id → symbol → TickerData (e.g. "gate" → "BTCUSDT" → {...})
pub type PriceMap = Arc<DashMap<String, HashMap<String, TickerData>>>;

/// Read two prices that coexisted. Only the first lock in either order
/// may block, even when both venues share one DashMap shard. Keep A until
/// B has been acquired, then release A before computing B's snapshot.
pub(crate) fn read_price_pair<T>(
    prices: &PriceMap,
    a: &str,
    b: &str,
    snapshot: impl Fn(&str, &HashMap<String, TickerData>) -> T,
    on_retry: impl FnOnce(),
) -> Option<(T, T)> {
    read_price_pair_with_final_try(prices, a, b, snapshot, on_retry, || false)
}

/// Discovery can opt into one more nonblocking read on a second conflict.
/// Both callbacks run without price guards. A missing venue is not contention.
pub(crate) fn read_price_pair_with_final_try<T>(
    prices: &PriceMap,
    a: &str,
    b: &str,
    snapshot: impl Fn(&str, &HashMap<String, TickerData>) -> T,
    on_retry: impl FnOnce(),
    retry_again: impl FnOnce() -> bool,
) -> Option<(T, T)> {
    use dashmap::try_result::TryResult;
    {
        let left = prices.get(a)?;
        let first = snapshot(a, &left);
        match prices.try_get(b) {
            TryResult::Present(right) => {
                drop(left);
                return Some((first, snapshot(b, &right)));
            }
            TryResult::Absent => return None,
            TryResult::Locked => {}
        }
    }
    // Wait for B without holding A, then try A immediately.
    on_retry();
    let right = prices.get(b)?;
    let (left, right) = match prices.try_get(a) {
        TryResult::Present(left) => (left, right),
        TryResult::Absent => return None,
        TryResult::Locked => {
            drop(right);
            if !retry_again() {
                return None;
            }
            let TryResult::Present(left) = prices.try_get(a) else { return None };
            let TryResult::Present(right) = prices.try_get(b) else { return None };
            (left, right)
        }
    };
    let first = snapshot(a, &left);
    drop(left);
    Some((first, snapshot(b, &right)))
}

/// Allow one missed refresh and 30s for network delays. Binance polls every
/// 300s and KuCoin waits 60s between requests. Quotes never extend this TTL.
pub(crate) fn turnover_is_fresh(exchange: &str, now: i64, started_ms: i64) -> bool {
    let limit = if exchange == "binance" { 630_000 } else { 150_000 };
    started_ms > 0 && (0..=limit).contains(&now.saturating_sub(started_ms))
}

/// Live L2 orderbook depth — updated by the fastest validated venue WS feed.
/// Key: "exchange:PAIR" (e.g. "binance:BTCUSDT")
/// Value: (bids, asks) where each is Vec<(price, size_in_base_asset)> sorted by best first.
pub type L2OrderbookMap = Arc<DashMap<String, L2Snapshot>>;

#[derive(Clone, Debug, Default)]
pub struct L2Snapshot {
    /// True only for a validated KuCoin Pro frame. Keep provenance under
    /// the same book lock so a newer fallback cannot inherit Pro readiness.
    pub kucoin_pro: bool,
    /// Validated end sequence of this KuCoin Pro frame, zero for any other source.
    pub kucoin_pro_sequence: i64,
    /// Binance final update ID (u or lastUpdateId), zero for other sources.
    pub binance_update_id: i64,
    /// Binance T or KuCoin Pro delta d.M, in milliseconds. Zero for
    /// snapshots without a separate transaction freshness requirement.
    pub transaction_ms: i64,
    /// Sorted descending by price (best bid first)
    pub bids: Vec<(f64, f64)>,
    /// Sorted ascending by price (best ask first)
    pub asks: Vec<(f64, f64)>,
    /// Exchange-side unix millis of last update (used for per-book freshness)
    pub updated_ms: i64,
    /// Local unix millis when this snapshot was received (used for cross-exchange skew)
    pub received_ms: i64,
}

impl L2Snapshot {
    pub(crate) fn oldest_source_ms(&self) -> i64 {
        if self.transaction_ms > 0 {
            self.updated_ms.min(self.transaction_ms)
        } else {
            self.updated_ms
        }
    }
}

static KUCOIN_PRO_SAME_MS_UPDATES: AtomicU64 = AtomicU64::new(0);

pub(crate) fn kucoin_pro_same_ms_updates() -> u64 {
    KUCOIN_PRO_SAME_MS_UPDATES.load(Ordering::Relaxed)
}

/// Redundant streams and the REST fallback can finish in either order. The
/// timestamp comparison and replacement must hold the same shard lock. Release
/// it before taking a venue price lock (discovery can take them in reverse).
pub(crate) fn store_newer_book(
    books: &L2OrderbookMap,
    key: String,
    book: L2Snapshot,
) -> bool {
    use dashmap::mapref::entry::Entry;
    if book.updated_ms <= 0 || book.received_ms <= 0 {
        return false;
    }
    let binance = key.starts_with("binance:");
    if binance
        && !matches!(
            (book.binance_update_id, book.transaction_ms),
            (0, 0) | (1.., 1..)
        )
    {
        return false;
    }
    match books.entry(key) {
        Entry::Occupied(mut current) => {
            let previous = current.get();
            // A later Binance event time (E) can still carry an older REST or WS book.
            if binance
                && ((previous.binance_update_id > 0
                    && book.binance_update_id <= previous.binance_update_id)
                    || (previous.transaction_ms > 0
                        && book.transaction_ms < previous.transaction_ms))
            {
                return false;
            }
            // KuCoin can push multiple contiguous Pro deltas in one millisecond.
            // Only their own sequence can order a tie. Keep both clocks as sent.
            let later_pro_frame = book.updated_ms == previous.updated_ms
                && current.key().starts_with("kucoin:")
                && previous.kucoin_pro
                && book.kucoin_pro
                && previous.kucoin_pro_sequence > 0
                && book.kucoin_pro_sequence > previous.kucoin_pro_sequence
                && book.received_ms >= previous.received_ms;
            if book.updated_ms <= previous.updated_ms && !later_pro_frame {
                return false;
            }
            current.insert(book);
            if later_pro_frame {
                KUCOIN_PRO_SAME_MS_UPDATES.fetch_add(1, Ordering::Relaxed);
            }
        }
        Entry::Vacant(slot) => {
            slot.insert(book);
        }
    }
    true
}

/// Fired after every WS tick update. Engine wakes up and recomputes spreads.
pub type UpdateSignal = Arc<Notify>;

#[derive(Clone, Debug)]
pub struct FundingInfo {
    pub rate: f64,    // current funding rate (e.g. 0.0001 = 0.01%)
    pub next_ts: i64, // unix timestamp (ms) of next funding apply
    pub fetched_at: i64, // start of the public request, in epoch milliseconds
}

#[derive(Clone)]
pub struct PositionSnapshot {
    pub requested_ms: i64,
    pub received_ms: i64,
    pub positions: Vec<crate::engine::exchanges::traits::PositionInfo>,
}

/// One account response. Its age starts at request time, not arrival.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct FeeQuote {
    pub rate: f64,
    pub requested_ms: i64,
}

impl FeeQuote {
    pub(crate) fn rate_for_window(self, now: i64, required_ms: i64) -> Option<f64> {
        ((0.0..=0.01).contains(&self.rate)
            && crate::engine::utils::fee_covers_window(self.requested_ms, now, required_ms))
            .then_some(self.rate)
    }
}

#[derive(Clone)]
pub struct DiagnosticL2Nomination {
    pub row: shared::SpreadRow,
    /// Why this route is being observed. Diagnostic nominations never
    /// authorize private preflight or order placement.
    pub capture_reason: &'static str,
    pub nominated_ms: i64,
    pub expires_ms: i64,
}

/// Every active leg retains its stream. Only an OPEN position may also
/// use idle public refresh capacity, in the units recorded on entry.
#[derive(Clone)]
pub struct OwnedBook {
    pub key: String,
    pub open_grid: Option<(f64, f64)>,
}

#[derive(Clone)]
pub struct EngineContext {
    pub specifications: Arc<DashMap<String, crate::engine::specification::Specification>>,
    /// Binance pair → exchangeInfo request time for explicit TRADIFI_PERPETUAL rows.
    /// Used only for history scheduling and diagnostics.
    pub(crate) binance_tradifi_ms: Arc<DashMap<String, i64>>,
    pub multipliers: Arc<DashMap<String, f64>>,
    pub launch_times: Arc<DashMap<String, i64>>,
    pub tick_sizes: Arc<DashMap<String, f64>>,
    pub balances: Arc<DashMap<String, f64>>,
    pub balances_updated_ms: Arc<DashMap<String, i64>>,
    /// Keyed by exchange:pair. Readers must distinguish a cold cache from a stale quote.
    pub(crate) fee_quotes: Arc<DashMap<String, FeeQuote>>,
    /// Latest pre-entry confirmation that a symbol has no resting orders.
    /// Keyed by exchange:pair and refreshed during candidate prewarm, never in
    /// the signal-to-order path.
    pub open_orders_clear_ms: Arc<DashMap<String, i64>>,
    #[allow(dead_code)]
    pub leverage_set: Arc<DashMap<String, bool>>,
    pub exchange_cooldown: Arc<DashMap<String, i64>>,
    pub pair_cooldown: Arc<DashMap<String, i64>>,
    pub funding_rates: Arc<DashMap<String, FundingInfo>>,
    /// Live flag: true = exchange recently rejected an order due to insufficient balance/margin.
    /// Set immediately on API rejection. Cleared by start_balance_fetcher when balance recovers.
    /// Prevents entering trades on an exchange that has no margin, avoiding asymmetric fills.
    pub balance_low: Arc<DashMap<String, bool>>,
    pub margin_balances: Arc<DashMap<String, f64>>,
    pub positions: Arc<DashMap<String, Vec<crate::engine::exchanges::traits::PositionInfo>>>,
    pub positions_updated_ms: Arc<DashMap<String, i64>>,
    pub managed_positions: Arc<DashMap<String, PositionSnapshot>>,
    /// Guard against parallel close attempts on the same trade_id.
    /// Set to true when a close is in-flight; cleared when the spawn finishes.
    pub closing_in_flight: Arc<DashMap<i64, bool>>,
    pub owned_l2_wanted: Arc<tokio::sync::RwLock<Vec<OwnedBook>>>,
    pub supervisor_tick_ms: Arc<std::sync::atomic::AtomicI64>,
    /// A completed entry can interrupt the supervisor's periodic wait.
    pub supervisor_wake: Arc<Notify>,
    /// Risk Kill-Switch: Number of consecutive delta trims. Reset on successful symmetric execution.
    pub consecutive_trims: Arc<std::sync::atomic::AtomicU32>,
    /// Risk exits since the last operator reset (process-local). A successful
    /// entry does not prove profitability and must not reset this counter.
    pub consecutive_failures: Arc<std::sync::atomic::AtomicU32>,
    /// Risk Kill-Switch: If true, engine stops opening new trades until manual reset.
    pub is_killed: Arc<std::sync::atomic::AtomicBool>,
    /// Local drain must not suppress, persist, or reset the risk kill switch.
    pub(crate) stopping: Arc<std::sync::atomic::AtomicBool>,
    /// Live L2 orderbook depth cache — updated by WS collectors in real-time.
    pub l2_books: L2OrderbookMap,
    /// Demand-driven L2 subscription set — keys like "bybit:HUSDT".
    /// Populated by scanner (spread rows) + cycle (open trades).
    /// Collectors subscribe only to pairs present here.
    pub l2_wanted: Arc<DashSet<String>>,
    /// Leased public-only warm routes. A changing L1 rank must not continually
    /// restart multi-second initial snapshots. Never used for trade admission.
    pub public_l2_warm_rows: Arc<DashMap<String, DiagnosticL2Nomination>>,
    /// Economically interesting public-L1 routes retained through their holding horizon for passive
    /// L2 diagnosis even though a safety gate prevents them from trading.
    pub diagnostic_l2_rows: Arc<DashMap<String, DiagnosticL2Nomination>>,
    pub diagnostic_l2_nominations: Arc<std::sync::atomic::AtomicU64>,
    /// Last scanner-cycle funnel snapshot (overwritten each cycle).
    pub scanner_status: Arc<DashMap<String, u64>>,
    /// Cumulative managed-entry funnel since process start. Exposed by /health so
    /// production audits can distinguish "no signal" from a failed preflight.
    pub entry_decisions: Arc<DashMap<String, u64>>,
    /// Profiles DB connection — used for kill-switch status persistence in server_cache.
    pub profiles_db: Option<tokio_rusqlite::Connection>,
}

impl EngineContext {
    pub(crate) fn fee_quote(&self, key: &str) -> Option<FeeQuote> {
        self.fee_quotes.get(key).map(|quote| *quote)
    }

    pub(crate) fn store_fee_quote(&self, key: String, rate: f64, requested_ms: i64) -> bool {
        use dashmap::mapref::entry::Entry;
        if requested_ms <= 0 || !(0.0..=0.01).contains(&rate) {
            return false;
        }
        let quote = FeeQuote { rate, requested_ms };
        match self.fee_quotes.entry(key) {
            Entry::Occupied(mut entry) => {
                // A late reply cannot overwrite newer evidence. Equal clocks
                // are ambiguous unless both represent the very same quote.
                if requested_ms <= entry.get().requested_ms {
                    return *entry.get() == quote;
                }
                entry.insert(quote);
            }
            Entry::Vacant(entry) => {
                entry.insert(quote);
            }
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn seed_fee_quote(&self, key: String, rate: f64, requested_ms: i64) {
        self.fee_quotes.insert(key, FeeQuote { rate, requested_ms });
    }

    pub(crate) fn entries_halted(&self) -> bool {
        use std::sync::atomic::Ordering;
        self.stopping.load(Ordering::Acquire) || self.is_killed.load(Ordering::Acquire)
    }

    pub fn binance_tradifi(&self, pair: &str, now: i64) -> bool {
        let fresh = self.binance_tradifi_ms.get(pair).is_some_and(|stamp| {
            crate::engine::utils::local_timestamp_is_fresh(now, *stamp, 600_000)
        });
        // A refresh can briefly expose both versions. Keep the route in that case.
        fresh && !self.specifications.contains_key(
            &crate::engine::utils::exchange_pair_key("binance", pair),
        )
    }
}

impl Default for EngineContext {
    fn default() -> Self {
        Self {
            multipliers: Arc::new(DashMap::new()),
            launch_times: Arc::new(DashMap::new()),
            tick_sizes: Arc::new(DashMap::new()),
            balances: Arc::new(DashMap::new()),
            balances_updated_ms: Arc::new(DashMap::new()),
            fee_quotes: Arc::new(DashMap::new()),
            open_orders_clear_ms: Arc::new(DashMap::new()),
            leverage_set: Arc::new(DashMap::new()),
            exchange_cooldown: Arc::new(DashMap::new()),
            pair_cooldown: Arc::new(DashMap::new()),
            specifications: Arc::new(DashMap::new()),
            binance_tradifi_ms: Arc::new(DashMap::new()),
            funding_rates: Arc::new(DashMap::new()),
            balance_low: Arc::new(DashMap::new()),
            margin_balances: Arc::new(DashMap::new()),
            positions: Arc::new(DashMap::new()),
            positions_updated_ms: Arc::new(DashMap::new()),
            managed_positions: Arc::new(DashMap::new()),
            closing_in_flight: Arc::new(DashMap::new()),
            owned_l2_wanted: Arc::new(tokio::sync::RwLock::new(Vec::new())),
            supervisor_tick_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            supervisor_wake: Arc::new(Notify::new()),
            consecutive_trims: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            consecutive_failures: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            is_killed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stopping: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            l2_books: Arc::new(DashMap::new()),
            l2_wanted: Arc::new(DashSet::new()),
            public_l2_warm_rows: Arc::new(DashMap::new()),
            diagnostic_l2_rows: Arc::new(DashMap::new()),
            diagnostic_l2_nominations: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            scanner_status: Arc::new(DashMap::new()),
            entry_decisions: Arc::new(DashMap::new()),
            profiles_db: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fee_publication_keeps_the_request_time_with_its_rate_across_late_replies() {
        let ctx = EngineContext::default();
        let worker = ctx.clone();
        let key = "binance:TESTUSDT";
        assert!(ctx.store_fee_quote(key.into(), 0.0005, 1_000));
        let prior = worker.fee_quote(key).unwrap();
        assert!(worker.store_fee_quote(key.into(), 0.0007, 1_002));
        assert!(!ctx.store_fee_quote(key.into(), 0.0004, 1_001));
        assert!(!ctx.store_fee_quote(key.into(), 0.0004, 1_002));
        assert!(ctx.store_fee_quote(key.into(), 0.0007, 1_002));
        assert!(!ctx.store_fee_quote(key.into(), f64::NAN, 1_003));
        assert!(!ctx.store_fee_quote(key.into(), 0.0004, 0));
        let latest = worker.fee_quote(key).unwrap();
        assert_eq!((prior.rate, prior.requested_ms), (0.0005, 1_000));
        assert_eq!((latest.rate, latest.requested_ms), (0.0007, 1_002));
        assert_eq!(latest.rate_for_window(1_001, 0), None);
        let end = 1_002 + crate::engine::utils::FEE_TTL_MS;
        assert_eq!(latest.rate_for_window(end, 0), Some(0.0007));
        assert_eq!(latest.rate_for_window(end, 1), None);
    }

    #[test]
    fn shutdown_blocks_admission_without_masking_a_new_risk_halt() {
        use std::sync::atomic::Ordering;
        let ctx = EngineContext::default();
        let worker = ctx.clone();
        assert!(!worker.entries_halted());
        ctx.stopping.store(true, Ordering::Release);
        assert!(worker.entries_halted());
        assert!(!worker.is_killed.load(Ordering::Acquire));
        worker.is_killed.store(true, Ordering::Release);
        ctx.stopping.store(false, Ordering::Release);
        assert!(ctx.entries_halted());
    }

    #[test]
    fn final_price_try_discards_both_earlier_reads_and_never_waits_for_a_writer() {
        use dashmap::try_result::TryResult;
        use std::cell::Cell;

        // Select independent shards so the first writer blocks only B.
        let prices = PriceMap::default();
        let a = "0";
        for i in 0..64 {
            prices.insert(i.to_string(), HashMap::new());
        }
        let b = {
            let _left = prices.get(a).unwrap();
            (1..64).map(|i| i.to_string())
                .find(|key| matches!(prices.try_get_mut(key), TryResult::Present(_)))
                .unwrap()
        };
        let b = b.as_str();
        let writer = prices.get_mut(b).unwrap();
        assert_eq!(
            read_price_pair_with_final_try(
                &prices, a, b, |name, _| name == a,
                || drop(writer),
                || panic!("a single conflict must need only one retry"),
            ),
            Some((true, false)),
        );
        for busy in [None, Some(a), Some(b)] {
            for key in [a, b] {
                prices.get_mut(key).unwrap().insert("PAIR".into(), TickerData::default());
            }
            let writer = Cell::new(prices.get_mut(b));
            let mut final_try = false;
            let pair = read_price_pair_with_final_try(
                &prices, a, b, |_, venue| venue["PAIR"].bid,
                || {
                    drop(writer.take());
                    writer.set(prices.get_mut(a));
                },
                || {
                    final_try = true;
                    drop(writer.take());
                    for (key, bid) in [(a, 101.0), (b, 99.0)] {
                        let TryResult::Present(mut venue) = prices.try_get_mut(key) else {
                            panic!("a price guard survived the second conflict");
                        };
                        venue.get_mut("PAIR").unwrap().bid = bid;
                    }
                    writer.set(busy.and_then(|key| prices.get_mut(key)));
                    true
                },
            );
            assert!(final_try);
            assert_eq!(pair, busy.is_none().then_some((101.0, 99.0)));
        }
    }

    #[test]
    fn a_late_or_duplicate_book_cannot_change_receipt_time_or_prices() {
        let books = L2OrderbookMap::default();
        let key = "test:PAIR";
        let write = |updated_ms, received_ms, price| {
            store_newer_book(&books, key.to_string(), L2Snapshot {
                kucoin_pro: false,
                kucoin_pro_sequence: 0,
                bids: vec![(price, 1.0)],
                asks: vec![(price + 1.0, 1.0)],
                updated_ms,
                received_ms,
                ..Default::default()
            })
        };
        assert!(write(900, 920, 5.0));
        assert!(write(950, 970, 6.0));
        assert!(!write(930, 980, 4.0));
        assert!(!write(950, 990, 3.0));
        let current = books.get(key).unwrap();
        assert_eq!((current.updated_ms, current.received_ms), (950, 970));
        assert_eq!(current.bids[0].0, 6.0);
    }

    fn binance_book(updated_ms: i64, id: i64, transaction_ms: i64) -> L2Snapshot {
        L2Snapshot {
            updated_ms,
            received_ms: updated_ms + 10,
            binance_update_id: id,
            transaction_ms,
            ..Default::default()
        }
    }

    #[test]
    fn binance_requires_complete_metadata_and_keeps_it_once_seen() {
        let books = L2OrderbookMap::default();
        let key = "binance:PAIR";
        let write = |book| store_newer_book(&books, key.into(), book);
        for (id, time) in [(0, 99), (1, 0), (-1, 99), (1, -1), (-1, -1)] {
            assert!(!write(binance_book(100, id, time)));
        }
        assert!(books.is_empty());
        assert!(write(binance_book(100, 0, 0)));
        assert_eq!(books.get(key).unwrap().oldest_source_ms(), 100);
        assert!(write(binance_book(101, 1, 99)));
        assert!(!write(binance_book(102, 0, 0)));
        assert_eq!(books.get(key).unwrap().oldest_source_ms(), 99);
    }

    #[test]
    fn binance_orders_books_by_event_time_id_and_transaction_time() {
        let books = L2OrderbookMap::default();
        let key = "binance:PAIR";
        let write = |book| store_newer_book(&books, key.into(), book);
        assert!(write(binance_book(100, 10, 99)));
        for (event, id, transaction) in [
            (99, 11, 100),
            (100, 11, 100),
            (101, 9, 100),
            (101, 10, 100),
            (101, 11, 98),
        ] {
            assert!(!write(binance_book(event, id, transaction)));
        }
        assert_eq!(books.get(key).unwrap().received_ms, 110);
        assert!(write(binance_book(101, 11, 99)));
        assert!(write(binance_book(102, 12, 103)));
        assert_eq!(books.get(key).unwrap().oldest_source_ms(), 102);
    }

    #[test]
    fn equal_millisecond_requires_two_ordered_kucoin_pro_frames() {
        let pro = |seq, received_ms| L2Snapshot {
            kucoin_pro: true,
            kucoin_pro_sequence: seq,
            updated_ms: 9_900,
            received_ms,
            bids: vec![(100.0, 1.0)],
            asks: vec![(101.0, 1.0)],
            ..Default::default()
        };
        let fallback = L2Snapshot { kucoin_pro: false, ..pro(0, 10_000) };
        let key = "kucoin:SEQUSDT";
        for (route, first, second) in [
            (key, pro(4, 10_000), pro(4, 10_001)),
            (key, pro(4, 10_000), pro(3, 10_001)),
            (key, pro(4, 10_000), pro(5, 9_999)),
            (key, pro(0, 10_000), pro(5, 10_001)),
            (key, pro(4, 10_000), fallback.clone()),
            (key, fallback.clone(), pro(5, 10_001)),
            (key, pro(4, 10_000), L2Snapshot { kucoin_pro: false, ..pro(5, 10_001) }),
            ("binance:SEQUSDT", pro(4, 10_000), pro(5, 10_001)),
        ] {
            let books = L2OrderbookMap::default();
            assert!(store_newer_book(&books, route.into(), first.clone()));
            assert!(!store_newer_book(&books, route.into(), second));
            let current = books.get(route).unwrap();
            assert_eq!(current.kucoin_pro_sequence, first.kucoin_pro_sequence);
            assert_eq!(current.received_ms, first.received_ms);
            assert_eq!(current.kucoin_pro, first.kucoin_pro);
        }
        let books = L2OrderbookMap::default();
        let write = |book| store_newer_book(&books, key.into(), book);
        assert!(write(pro(4, 10_000)));
        assert!(write(pro(5, 10_000)));
        assert!(write(pro(7, 10_001)));
        assert!(!write(L2Snapshot { updated_ms: 9_899, ..pro(8, 10_002) }));
        assert_eq!(books.get(key).unwrap().kucoin_pro_sequence, 7);
        assert!(write(L2Snapshot { updated_ms: 9_901, ..fallback }));
        assert!(!books.get(key).unwrap().kucoin_pro);
    }
}
