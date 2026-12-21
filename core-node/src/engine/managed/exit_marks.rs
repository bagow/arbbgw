//! Descriptive exit valuations only. No inputs to the trading decisions.
use super::{JournalOrder, ManagedTrade};
use crate::engine::scanner::{BookRejection, ExitQuoteResult, ExitRejection};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const CAPACITY: usize = 64;

pub(super) type Handle = Arc<Mutex<Marks>>;

pub(super) fn attach_to_decision(history: Option<&Handle>, decision: &mut serde_json::Value) {
    if let Some(marks) = history.and_then(|h| h.lock().ok()) {
        decision["exit_marks"] = serde_json::json!(&*marks);
    }
}

/// One fixed-size record per OPEN trade, owned by a single supervisor.
/// TradeGuard serializes the tasks using each handle. No lock spans an await.
pub(super) struct Trackers {
    partial_through_ms: i64,
    open: HashMap<i64, Handle>,
}

impl Trackers {
    pub(super) fn new(start_ms: i64) -> Self {
        Self {
            partial_through_ms: start_ms,
            open: HashMap::new(),
        }
    }

    pub(super) fn retain_open(&mut self, trades: &[ManagedTrade]) {
        self.open
            .retain(|id, _| trades.iter().any(|t| t.id == *id && t.state == "OPEN"));
    }

    pub(super) fn for_open_trade(&mut self, id: i64, created_ms: i64) -> Option<Handle> {
        if let Some(history) = self.open.get(&id) {
            return Some(history.clone());
        }
        if self.open.len() >= CAPACITY {
            // If a slot frees up later, never present the suffix as a full run.
            self.partial_through_ms = self.partial_through_ms.max(created_ms);
            return None;
        }
        let history = Arc::new(Mutex::new(Marks {
            partial: created_ms <= self.partial_through_ms,
            ..Marks::default()
        }));
        self.open.insert(id, history.clone());
        Some(history)
    }
}

/// Match the entry hedge tolerance and reject even an unfilled prior exit.
pub(super) fn intact_pair(a: f64, b: f64, orders: &[JournalOrder]) -> bool {
    a > 1e-9
        && b > 1e-9
        && (a - b).abs() <= a.max(b) * 1e-8
        && !orders.iter().any(|o| o.request.reduce_only)
}

#[derive(Default, serde::Serialize)]
struct L2Rejections {
    missing_a: u64,
    missing_b: u64,
    exchange_age_a: u64,
    exchange_age_b: u64,
    receipt_age_a: u64,
    receipt_age_b: u64,
    invalid_a: u64,
    invalid_b: u64,
    depth_a: u64,
    depth_b: u64,
    changed: u64,
    skew: u64,
}

impl L2Rejections {
    fn record(&mut self, reason: ExitRejection) {
        use BookRejection::*;
        use ExitRejection::*;
        let count = match reason {
            A(Missing) => &mut self.missing_a,
            B(Missing) => &mut self.missing_b,
            A(ExchangeAge) => &mut self.exchange_age_a,
            B(ExchangeAge) => &mut self.exchange_age_b,
            A(ReceiptAge) => &mut self.receipt_age_a,
            B(ReceiptAge) => &mut self.receipt_age_b,
            A(Invalid) => &mut self.invalid_a,
            B(Invalid) => &mut self.invalid_b,
            A(Depth) => &mut self.depth_a,
            B(Depth) => &mut self.depth_b,
            Changed => &mut self.changed,
            Skew => &mut self.skew,
        };
        *count += 1;
    }
}

#[derive(Default, serde::Serialize)]
pub(super) struct Marks {
    partial: bool,
    first_ms: i64,
    last_ms: i64,
    first_l2_ms: Option<i64>,
    last_l2_ms: Option<i64>,
    max_l2_gap_ms: i64,
    l2_polls: u64,
    l2_price_runs: u64,
    l2_worst_changes_a: u64,
    l2_worst_changes_b: u64,
    l1_polls: u64,
    missing_polls: u64,
    l2_rejections: L2Rejections,
    best_vwap_pct: Option<f64>,
    best_vwap_ms: Option<i64>,
    worst_vwap_pct: Option<f64>,
    worst_vwap_ms: Option<i64>,
    best_limit_pct: Option<f64>,
    best_limit_ms: Option<i64>,
    worst_limit_pct: Option<f64>,
    worst_limit_ms: Option<i64>,
    #[serde(skip)]
    last_prices: Option<[f64; 4]>,
}

impl Marks {
    pub(super) fn observe(
        &mut self,
        ms: i64,
        exit_quote: ExitQuoteResult,
        net_pct: Option<f64>,
        worst_pct: Option<f64>,
    ) {
        if ms < self.last_ms {
            self.partial = true;
            return;
        }
        // Begin at the first valuation of the filled pair, not the timestamp
        // of the entry intent. Include leading and trailing periods without L2.
        if self.first_ms == 0 {
            self.first_ms = ms;
        }
        self.last_ms = ms;
        self.max_l2_gap_ms = self
            .max_l2_gap_ms
            .max(ms.saturating_sub(self.last_l2_ms.unwrap_or(self.first_ms)));
        let net = net_pct.filter(|v| v.is_finite());
        let limit = worst_pct.filter(|v| v.is_finite());
        let (Ok((a, b)), Some(vwap), Some(limit)) = (exit_quote, net, limit) else {
            // Count only a final rejection, never a recovered retry or a
            // missing valuation with usable books but non-finite PnL.
            if let Err(reason) = exit_quote {
                self.l2_rejections.record(reason);
            }
            if exit_quote.is_err() && net.is_some() {
                self.l1_polls += 1;
            } else {
                self.missing_polls += 1;
            }
            return;
        };
        // exit_quotes has already checked coverage, both clocks and skew.
        // Rechecking a fresh quote counts toward coverage, not as evidence
        // of a new market update. No change is inferred across missing polls.
        self.l2_polls += 1;
        self.first_l2_ms.get_or_insert(ms);
        self.last_l2_ms = Some(ms);
        let prices = [a.vwap, b.vwap, a.worst_price, b.worst_price];
        if self.last_prices != Some(prices) {
            // The first paired mark is the baseline. Compare only observed
            // full-size limits, leaving any unseen movement in gaps unknown.
            if let Some([_, _, worst_a, worst_b]) = self.last_prices {
                self.l2_worst_changes_a += u64::from(a.worst_price != worst_a);
                self.l2_worst_changes_b += u64::from(b.worst_price != worst_b);
            }
            self.last_prices = Some(prices);
            self.l2_price_runs += 1;
        }

        // Preserve the first occurrence of ties, including all-negative runs.
        if self.best_vwap_pct.is_none_or(|p| vwap > p) {
            self.best_vwap_pct = Some(vwap);
            self.best_vwap_ms = Some(ms);
        }
        if self.worst_vwap_pct.is_none_or(|p| vwap < p) {
            self.worst_vwap_pct = Some(vwap);
            self.worst_vwap_ms = Some(ms);
        }
        if self.best_limit_pct.is_none_or(|p| limit > p) {
            self.best_limit_pct = Some(limit);
            self.best_limit_ms = Some(ms);
        }
        if self.worst_limit_pct.is_none_or(|p| limit < p) {
            self.worst_limit_pct = Some(limit);
            self.worst_limit_ms = Some(ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::book::DepthQuote;

    fn prices(vwap: f64, worst_price: f64) -> ExitQuoteResult {
        Ok((
            DepthQuote { vwap, worst_price },
            DepthQuote {
                vwap: 10.0,
                worst_price: 10.0,
            },
        ))
    }

    #[test]
    fn rejection_keys_identify_one_check_per_failed_poll() {
        use BookRejection::*;
        use ExitRejection::*;
        let mut m = Marks::default();
        let cases = [
            (A(Missing), "missing_a"), (B(Missing), "missing_b"),
            (A(ExchangeAge), "exchange_age_a"), (B(ExchangeAge), "exchange_age_b"),
            (A(ReceiptAge), "receipt_age_a"), (B(ReceiptAge), "receipt_age_b"),
            (A(Invalid), "invalid_a"), (B(Invalid), "invalid_b"),
            (A(Depth), "depth_a"), (B(Depth), "depth_b"),
            (Changed, "changed"), (Skew, "skew"),
        ];
        for (i, (reason, key)) in cases.into_iter().enumerate() {
            m.observe(100 + i as i64, Err(reason), Some(0.0), None);
            let counts = serde_json::json!(&m.l2_rejections);
            assert_eq!(counts[key], 1);
            let fields = counts.as_object().unwrap();
            assert_eq!(fields.len(), cases.len());
            assert_eq!(fields.values().map(|n| n.as_u64().unwrap()).sum::<u64>(), m.l1_polls);
        }
    }

    #[test]
    fn signed_extrema_use_independent_times_and_ignore_fallbacks() {
        let mut m = Marks::default();
        m.observe(100, Err(ExitRejection::Changed), Some(1.0), None);
        m.observe(120, prices(9.98, 9.97), Some(-0.2), Some(-0.3));
        m.observe(130, prices(9.98, 9.97), Some(-0.2), Some(-0.3));
        m.observe(135, Err(ExitRejection::Skew), None, None);
        m.observe(140, prices(9.98, 9.97), Some(-0.2), Some(-0.3));
        m.observe(150, prices(9.99, 9.96), Some(-0.1), Some(-0.4));
        m.observe(190, Err(ExitRejection::Changed), Some(-2.0), None);
        let json = serde_json::json!(m);
        assert_eq!(json["best_vwap_pct"], -0.1);
        assert_eq!(json["best_vwap_ms"], 150);
        assert_eq!(json["worst_vwap_pct"], -0.2);
        assert_eq!(json["worst_vwap_ms"], 120);
        assert_eq!(json["best_limit_pct"], -0.3);
        assert_eq!(json["best_limit_ms"], 120);
        assert_eq!(json["worst_limit_pct"], -0.4);
        assert_eq!(json["worst_limit_ms"], 150);
        assert_eq!((m.first_ms, m.last_ms), (100, 190));
        assert_eq!((m.first_l2_ms, m.last_l2_ms), (Some(120), Some(150)));
        assert_eq!(m.max_l2_gap_ms, 40);
        assert_eq!((m.l2_polls, m.l2_price_runs), (4, 2));
        assert_eq!((m.l2_worst_changes_a, m.l2_worst_changes_b), (1, 0));
        assert_eq!((m.l1_polls, m.missing_polls), (2, 1));
        assert_eq!(json["l2_rejections"]["changed"], 2);
        assert_eq!(json["l2_rejections"]["skew"], 1);
        assert!(json.get("last_prices").is_none());
    }

    #[test]
    fn no_l2_leaves_extrema_null_and_reports_whole_gap() {
        let mut m = Marks::default();
        m.observe(100, Err(ExitRejection::A(BookRejection::Missing)), None, None);
        m.observe(200, Err(ExitRejection::A(BookRejection::Missing)), Some(0.7), None);
        m.observe(350, prices(10.0, 9.0), Some(0.0), Some(f64::NAN));
        let json = serde_json::json!(m);
        assert!(json["best_vwap_pct"].is_null());
        assert!(json["worst_limit_ms"].is_null());
        assert!(json["first_l2_ms"].is_null());
        assert_eq!((m.l2_polls, m.l1_polls, m.missing_polls), (0, 1, 2));
        assert_eq!((m.l2_worst_changes_a, m.l2_worst_changes_b), (0, 0));
        assert_eq!(json["l2_rejections"]["missing_a"], 2);
        assert_eq!(json["l2_rejections"].as_object().unwrap().values()
            .map(|v| v.as_u64().unwrap()).sum::<u64>(), 2);
        assert_eq!(m.max_l2_gap_ms, 250);
    }

    #[test]
    fn unchanged_prices_measure_coverage_but_are_not_new_price_runs() {
        let mut m = Marks::default();
        m.observe(100, Err(ExitRejection::Skew), None, None);
        m.observe(200, prices(10.1, 10.0), Some(1.0), Some(0.0));
        assert_eq!(m.max_l2_gap_ms, 100);
        m.observe(250, prices(10.1, 10.0), Some(1.0), Some(0.0));
        m.observe(300, Err(ExitRejection::Skew), Some(1.0), None);
        m.observe(400, prices(10.1, 10.0), Some(1.0), Some(0.0));
        m.observe(410, prices(10.1, 9.99), Some(1.0), Some(-0.1));
        assert_eq!(m.max_l2_gap_ms, 150);
        assert_eq!(m.last_l2_ms, Some(410));
        assert_eq!(m.best_vwap_ms, Some(200));
        assert_eq!((m.l2_polls, m.l2_price_runs), (4, 2));
    }

    #[test]
    fn decision_counts_only_observed_changes_in_each_full_size_limit() {
        let history = Trackers::new(0).for_open_trade(1, 1).unwrap();
        let mut decision = serde_json::json!({"worst_a": 9.9, "worst_b": 10.1});
        {
            let mut m = history.lock().unwrap();
            m.observe(100, prices(10.0, 10.0), Some(0.0), Some(0.0));
            m.observe(110, prices(10.0, 10.0), Some(0.0), Some(0.0));
            m.observe(120, prices(10.1, 10.0), Some(0.1), Some(0.0));
            m.observe(130, Err(ExitRejection::Changed), Some(-0.2), None);
            m.observe(140, prices(10.1, 10.0), Some(0.1), Some(0.0));
            assert_eq!((m.l2_worst_changes_a, m.l2_worst_changes_b), (0, 0));

            m.observe(150, prices(10.1, 9.9), Some(0.1), Some(-0.1));
            let (a, mut b) = prices(10.1, 9.9).unwrap();
            b.worst_price = 10.1;
            m.observe(160, Ok((a, b)), Some(0.1), Some(-0.2));
            m.observe(170, prices(10.1, 9.9), Some(0.1), Some(-0.1));
            m.observe(180, Ok((a, b)), Some(0.1), Some(-0.2));
        }
        attach_to_decision(Some(&history), &mut decision);
        assert_eq!(decision["worst_a"], 9.9);
        assert_eq!(decision["worst_b"], 10.1);
        let marks = &decision["exit_marks"];
        assert_eq!(marks["l2_worst_changes_a"], 1);
        assert_eq!(marks["l2_worst_changes_b"], 3);
        assert_eq!(marks["l2_price_runs"], 6);
        assert_eq!(marks["l2_polls"], 8);
        assert_eq!(marks["l1_polls"], 1);
        assert!(marks.get("last_prices").is_none());
    }

    #[test]
    fn restart_and_overflow_never_imply_a_complete_window() {
        let mut records = Trackers::new(1_000);
        let old = records.for_open_trade(1, 500).unwrap();
        assert!(old.lock().unwrap().partial);
        for id in 2..=CAPACITY as i64 {
            assert!(
                !records
                    .for_open_trade(id, 1_200)
                    .unwrap()
                    .lock()
                    .unwrap()
                    .partial
            );
        }
        assert!(records.for_open_trade(100, 1_300).is_none());
        assert!(Arc::ptr_eq(&old, &records.for_open_trade(1, 500).unwrap()));
        records.retain_open(&[]);
        assert_eq!(Arc::strong_count(&old), 1);
        assert!(
            records
                .for_open_trade(100, 1_300)
                .unwrap()
                .lock()
                .unwrap()
                .partial
        );
        assert!(
            !records
                .for_open_trade(101, 1_310)
                .unwrap()
                .lock()
                .unwrap()
                .partial
        );
    }
}
