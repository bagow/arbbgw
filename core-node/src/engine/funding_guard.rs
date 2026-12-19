//! New entries must have a known funding boundary. EMA trades exit before it;
//! explicitly admitted funding captures exit just after synchronized payments.
use super::utils::now_ms;
use crate::state::{EngineContext, FundingInfo};
use dashmap::mapref::entry::Entry;
use reqwest::Client;
use serde_json::Value;

pub const EXIT_BUFFER_MS: i64 = 60_000;
pub const CAPTURE_EXIT_DELAY_MS: i64 = 30_000;
const CAPTURE_MIN_LEAD_MS: i64 = 60_000;
const CAPTURE_MAX_LEAD_MS: i64 = 300_000;
pub(super) const CAPTURE_MAX_SETTLEMENT_SKEW_MS: i64 = 60_000;
const CAPTURE_SCHEDULE_REFRESH_MS: i64 = 300_000;
// The schedule is stable for hours, but the rate being captured is not. The
// preflight already refreshes open-order state every five seconds, so a
// thirty-second funding refresh adds little load and keeps entry fail-closed.
const CACHE_TTL_MS: i64 = 30_000;
const FETCH_TIMEOUT_MS: i64 = 3_000;

fn cache_key(exchange: &str, pair: &str) -> String {
    format!("{exchange}:{pair}")
}

fn valid_cached_timestamp(info: &FundingInfo, now: i64) -> Option<i64> {
    (now >= info.fetched_at
        && now - info.fetched_at <= CACHE_TTL_MS
        && info.next_ts > now
        && info.next_ts <= now + 86_400_000)
        .then_some(info.next_ts)
}

pub fn is_cached(ctx: &EngineContext, exchange: &str, pair: &str) -> bool {
    let now = now_ms();
    ctx.funding_rates
        .get(&cache_key(exchange, pair))
        .and_then(|info| valid_cached_timestamp(info.value(), now))
        .is_some()
}

/// Read an already-authorized funding boundary without performing network I/O.
/// The execution path uses only this accessor; refreshes happen during candidate
/// preparation, before a signal is eligible for dispatch.
pub fn cached_next(ctx: &EngineContext, exchange: &str, pair: &str) -> Option<i64> {
    let now = now_ms();
    ctx.funding_rates
        .get(&cache_key(exchange, pair))
        .and_then(|info| valid_cached_timestamp(info.value(), now))
}

pub fn cached_info(ctx: &EngineContext, exchange: &str, pair: &str) -> Option<FundingInfo> {
    let now = now_ms();
    ctx.funding_rates
        .get(&cache_key(exchange, pair))
        .and_then(|info| valid_cached_timestamp(info.value(), now).map(|_| info.value().clone()))
}

/// Snapshot recent per-contract probes once per scan.
/// Do not mix a single fresh leg with the other venue's slower ticker feed.
pub(crate) struct FundingSnapshot {
    now: i64,
    rates: std::collections::HashMap<String, std::collections::HashMap<String, FundingInfo>>,
}

impl FundingSnapshot {
    pub(crate) fn at(ctx: &EngineContext, now: i64) -> Self {
        let mut snapshot = Self { now, rates: Default::default() };
        for row in ctx.funding_rates.iter() {
            let Some((exchange, symbol)) = row.key().split_once(':') else {
                continue;
            };
            let info = row.value();
            let age = now.saturating_sub(info.fetched_at);
            let recent_payment = (CACHE_TTL_MS + 1..CAPTURE_SCHEDULE_REFRESH_MS).contains(&age)
                && capture_window(info.next_ts, info.next_ts, now, 0).is_some();
            if (valid_cached_timestamp(info, now).is_some() || recent_payment)
                && info.rate.is_finite() && info.rate.abs() <= 0.1
            {
                snapshot.rates.entry(symbol.to_owned()).or_default().insert(exchange.to_owned(), info.clone());
            }
        }
        snapshot
    }

    pub(crate) fn pair(&self, pair: &str, a: &str, b: &str) -> Option<(f64, f64)> {
        let venues = self.rates.get(pair)?;
        let (a, b) = (venues.get(a)?, venues.get(b)?);
        valid_cached_timestamp(a, self.now)?;
        valid_cached_timestamp(b, self.now)?;
        Some((a.rate, b.rate))
    }

    /// An expired differential can nominate a public refresh only. Never
    /// return its rates to price discovery or execution.
    pub(crate) fn expired_watch(&self, pair: &str, a: &str, b: &str) -> Option<(bool, i64, i64)> {
        let venues = self.rates.get(pair)?;
        let (a, b) = (venues.get(a)?, venues.get(b)?);
        if valid_cached_timestamp(a, self.now).is_some()
            && valid_cached_timestamp(b, self.now).is_some()
        {
            return None;
        }
        let edge = (a.rate - b.rate) * 100.0;
        (edge.abs() >= super::scanner_common::FUNDING_CAPTURE_WATCH_EDGE_PCT)
            .then_some((edge > 0.0, a.next_ts, b.next_ts))
    }
}

/// A clock probe needs public HTTP only. Keep leverage, open-order and depth
/// requests out of this lane until the two settlements are actually close.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CaptureWatch {
    Idle,
    Probe,
    /// Only a public refresh, behind every ordinary probe.
    Recheck,
    Near,
}

pub fn capture_watch(
    ctx: &EngineContext,
    exchange_a: &str,
    exchange_b: &str,
    pair: &str,
    max_holding_ms: i64,
    now: i64,
) -> CaptureWatch {
    let entry_lead = if max_holding_ms == 0 {
        CAPTURE_MAX_LEAD_MS
    } else {
        CAPTURE_MAX_LEAD_MS.min(max_holding_ms.saturating_sub(CAPTURE_EXIT_DELAY_MS))
    };
    if entry_lead <= CAPTURE_MIN_LEAD_MS {
        return CaptureWatch::Idle;
    }
    let read = |exchange: &str| {
        ctx.funding_rates
            .get(&cache_key(exchange, pair))
            .map(|info| info.value().clone())
    };
    let Some((a, b)) = read(exchange_a).zip(read(exchange_b)) else {
        return CaptureWatch::Probe;
    };
    if a.fetched_at > now || b.fetched_at > now || a.next_ts.min(b.next_ts) <= now {
        return CaptureWatch::Probe;
    }
    let age_a = now.saturating_sub(a.fetched_at);
    let age_b = now.saturating_sub(b.fetched_at);
    // Both venues can move their payments. Keep the existing periodic
    // refresh even when neither cached time looks actionable.
    if age_a.max(age_b) >= CAPTURE_SCHEDULE_REFRESH_MS {
        return CaptureWatch::Probe;
    }
    if a.next_ts.abs_diff(b.next_ts) > CAPTURE_MAX_SETTLEMENT_SKEW_MS as u64 {
        // A venue can change its settlement interval before the ordinary
        // five-minute refresh. Check only if the other venue's payment
        // would qualify *now* and the conflicting schedule has expired.
        // Keep the actual skew gate intact until both venues agree.
        let in_window = |ts| capture_window(ts, ts, now, max_holding_ms).is_some();
        return if (age_b > CACHE_TTL_MS && in_window(a.next_ts))
            || (age_a > CACHE_TTL_MS && in_window(b.next_ts))
        {
            CaptureWatch::Recheck
        } else {
            CaptureWatch::Idle
        };
    }
    if a.next_ts.min(b.next_ts) <= now + CAPTURE_MIN_LEAD_MS
        || a.next_ts.max(b.next_ts) > now + entry_lead + CACHE_TTL_MS
    {
        return CaptureWatch::Idle;
    }
    if valid_cached_timestamp(&a, now).is_none() || valid_cached_timestamp(&b, now).is_none() {
        return CaptureWatch::Probe;
    }
    CaptureWatch::Near
}

// A recheck cannot retry for a full TTL. If it reuses a leg that
// expires during the other request, successive probes can alternate legs
// without ever making both rates available to the scanner.
fn defer_public_recheck(ctx: &EngineContext, pair: &str, a: &str, b: &str, now: i64) -> bool {
    let read = |exchange| ctx.funding_rates.get(&cache_key(exchange, pair))
        .map(|info| info.value().clone());
    let Some((a, b)) = read(a).zip(read(b)) else { return false; };
    let (fresh, stale) = match (valid_cached_timestamp(&a, now), valid_cached_timestamp(&b, now)) {
        (Some(_), None) => (a, b),
        (None, Some(_)) => (b, a),
        _ => return false,
    };
    // The last millisecond of the TTL is still valid. Keep the lead
    // discoverable until retry and leave time for a complete HTTP request.
    let retry = fresh.fetched_at + CACHE_TTL_MS + 1;
    retry - now <= FETCH_TIMEOUT_MS
        && now.saturating_sub(stale.fetched_at) > CACHE_TTL_MS
        && retry.saturating_sub(stale.fetched_at) < CAPTURE_SCHEDULE_REFRESH_MS
        && fresh.next_ts.min(stale.next_ts) > retry + FETCH_TIMEOUT_MS + CAPTURE_MIN_LEAD_MS
}

// Once an ordinary pair has a slot, a mandatory fetch can outlive the
// opposite leg's remaining TTL. Waiting for a second slot can miss the
// settlement cutoff. Refresh only that exact expiring observation.
fn early_refresh_stamps(
    ctx: &EngineContext,
    (pair, a, b): (&str, &str, &str),
    now: i64,
    recheck: bool,
) -> (Option<i64>, Option<i64>) {
    if recheck {
        return (None, None);
    }
    let stamp = |exchange| {
        let info = ctx.funding_rates.get(&cache_key(exchange, pair))?;
        valid_cached_timestamp(info.value(), now)?;
        Some(info.fetched_at)
    };
    match (stamp(a), stamp(b)) {
        (Some(at), None) if now - at > CACHE_TTL_MS - FETCH_TIMEOUT_MS => (Some(at), None),
        (None, Some(at)) if now - at > CACHE_TTL_MS - FETCH_TIMEOUT_MS => (None, Some(at)),
        _ => (None, None),
    }
}

/// At most one public pair request per second and two concurrent pairs.
/// Per-route retry suppression lets the next venue pair use the following slot.
#[derive(Default)]
pub struct ScheduleProbes {
    last_ms: Option<i64>,
    attempts: std::collections::HashMap<String, i64>,
    slots: Option<std::sync::Arc<tokio::sync::Semaphore>>,
}

impl ScheduleProbes {
    fn reserve(
        &mut self,
        key: String,
        now: i64,
        recheck: bool,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        // Don't retry a speculative schedule change more often than the
        // rate TTL, even after a failed request. Ordinary probes keep their
        // shorter retry time if the schedule becomes actionable.
        let retry_ms = if recheck { CACHE_TTL_MS } else { 5_000 };
        if self.last_ms.is_some_and(|t| now.saturating_sub(t) < 1_000)
            || self.attempts.get(&key).is_some_and(|t| now.saturating_sub(*t) < retry_ms)
        {
            return None;
        }
        let slots = self.slots.get_or_insert_with(|| {
            std::sync::Arc::new(tokio::sync::Semaphore::new(2))
        });
        // Only this scheduler acquires permits. Other tasks can only
        // release them, so a recheck cannot take the last free slot.
        if recheck && slots.available_permits() < 2 {
            return None;
        }
        let permit = slots.clone().try_acquire_owned().ok()?;
        self.last_ms = Some(now);
        self.attempts.retain(|_, t| now.saturating_sub(*t) < CACHE_TTL_MS);
        self.attempts.insert(key, now);
        Some(permit)
    }

    fn reserve_route(
        &mut self,
        (pair, a, b): (&str, &str, &str),
        ctx: &EngineContext,
        now: i64,
        recheck: bool,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        if recheck && defer_public_recheck(ctx, pair, a, b, now) {
            return None;
        }
        self.reserve(format!("{pair}:{a}:{b}"), now, recheck)
    }

    pub fn schedule(
        &mut self,
        (pair, a, b): (&str, &str, &str),
        http: &Client,
        ctx: &std::sync::Arc<EngineContext>,
        now: i64,
        recheck: bool,
    ) -> bool {
        let Some(permit) = self.reserve_route((pair, a, b), ctx, now, recheck) else { return false; };
        let (http, ctx) = (http.clone(), ctx.clone());
        let (pair, a, b) = (pair.to_owned(), a.to_owned(), b.to_owned());
        tokio::spawn(async move {
            let _slot = permit;
            let started = std::time::Instant::now();
            let (refresh_a, refresh_b) = early_refresh_stamps(&ctx, (&pair, &a, &b), now_ms(), recheck);
            let (left, right) = tokio::join!(
                next_with_refresh(&http, &a, &pair, &ctx, refresh_a),
                next_with_refresh(&http, &b, &pair, &ctx, refresh_b),
            );
            let metric = if left.is_ok() && right.is_ok() {
                "funding_probes_ready_total"
            } else {
                tracing::warn!(
                    pair = probe_pair(&pair),
                    recheck,
                    duration_ms = started.elapsed().as_millis() as u64,
                    venue_a = probe_venue(&a),
                    result_a = ?left.map(|_| ()),
                    venue_b = probe_venue(&b),
                    result_b = ?right.map(|_| ()),
                    "Public funding probe failed"
                );
                "funding_probes_failed_total"
            };
            *ctx.scanner_status.entry(metric.to_string()).or_insert(0) += 1;
        });
        true
    }
}

pub fn deadline(next_a: i64, next_b: i64, now: i64, min_runway_ms: i64) -> Option<i64> {
    let next = next_a.min(next_b);
    // Do not open a position whose entire holding window fits before the
    // settlement: it would be market-closed minutes later, paying two more
    // taker legs for nothing.
    let runway = min_runway_ms.clamp(300_000, 3_600_000);
    // No new exposure in the runway immediately before settlement.
    (next > now + runway && next <= now + 86_400_000).then_some(next - EXIT_BUFFER_MS)
}

/// A funding capture must own both legs before both settlements and must close
/// shortly after the later one. The profile's ordinary holding limit remains
/// the hard upper bound, so this strategy cannot silently become a multi-hour
/// carry trade.
pub fn capture_window(
    next_a: i64,
    next_b: i64,
    now: i64,
    max_holding_ms: i64,
) -> Option<(i64, i64)> {
    let first = next_a.min(next_b);
    let settlement = next_a.max(next_b);
    let exit = settlement.checked_add(CAPTURE_EXIT_DELAY_MS)?;
    // max_holding_ms == 0 means "no holding limit" elsewhere; it must not
    // silently disable funding capture.
    let holding_ok = if max_holding_ms == 0 {
        true
    } else {
        max_holding_ms > CAPTURE_EXIT_DELAY_MS && exit - now <= max_holding_ms
    };
    (first > now + CAPTURE_MIN_LEAD_MS
        && settlement <= now + CAPTURE_MAX_LEAD_MS
        && next_a.abs_diff(next_b) <= CAPTURE_MAX_SETTLEMENT_SKEW_MS as u64
        && exit > now
        && holding_ok)
        .then_some((settlement, exit))
}

fn rate(value: &Value, key: &str) -> Option<f64> {
    value[key]
        .as_f64()
        .or_else(|| value[key].as_str().and_then(|raw| raw.parse().ok()))
        .filter(|rate: &f64| rate.is_finite() && rate.abs() <= 0.1)
}

pub(crate) fn kucoin_current_cycle_rate(data: &Value) -> Option<f64> {
    // Verified against the live API (2026-12-15): for period=1
    // `fundingFeeRate` is the rate charged at the upcoming settlement
    // (`lastTimeFundingRate` is the previous settled one), and
    // `predictedFundingFeeRate` is usually null. Prefer the prediction when
    // the venue actually publishes it.
    match data["period"].as_i64() {
        // KuCoin documents period=0 as a cross-period record that is not
        // charged in the current cycle.
        Some(0) => Some(0.0),
        Some(1) => rate(data, "predictedFundingFeeRate").or_else(|| rate(data, "fundingFeeRate")),
        _ => None,
    }
}

fn probe_pair(pair: &str) -> &str {
    if (5..=48).contains(&pair.len())
        && pair.ends_with("USDT")
        && pair.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        pair
    } else {
        "invalid"
    }
}

fn probe_venue(exchange: &str) -> &str {
    match exchange {
        "binance" | "gate" | "kucoin" => exchange,
        _ => "unknown",
    }
}

// Both the public probe and candidate preflight log these errors. Never carry
// a URL, response text, header or arbitrary error string across this boundary.
#[derive(Debug, PartialEq, Eq)]
pub enum FundingError {
    InvalidSymbol,
    UnsupportedVenue,
    LocalLimit,
    HttpLimit(u16),
    Http(u16),
    Timeout,
    Connect,
    Decode,
    Transport,
    VenueRejected,
    SymbolMismatch,
    MissingSchedule,
    MissingRate,
    StaleSchedule,
}

impl FundingError {
    fn http(status: u16) -> Self {
        match status {
            418 | 429 => Self::HttpLimit(status),
            _ => Self::Http(status),
        }
    }
}

impl From<reqwest::Error> for FundingError {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if let Some(status) = error.status() {
            Self::http(status.as_u16())
        } else if error.is_connect() {
            Self::Connect
        } else if error.is_decode() {
            Self::Decode
        } else {
            Self::Transport
        }
    }
}

async fn fetch_next(http: &Client, exchange: &str, pair: &str) -> Result<FundingInfo, FundingError> {
    if !pair.ends_with("USDT") || !pair.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(FundingError::InvalidSymbol);
    }
    let (url, symbol) = match exchange {
        "binance" => (
            format!("https://fapi.binance.com/fapi/v1/premiumIndex?symbol={pair}"),
            pair.to_owned(),
        ),
        "gate" => {
            let s = format!("{}_USDT", pair.strip_suffix("USDT").unwrap());
            (
                format!("https://api.gateio.ws/api/v4/futures/usdt/contracts/{s}"),
                s,
            )
        }
        "kucoin" => {
            let s = super::exchanges::kucoin::managed_kucoin_symbol(pair);
            (
                format!("https://api-futures.kucoin.com/api/v1/contracts/{s}"),
                s,
            )
        }
        _ => return Err(FundingError::UnsupportedVenue),
    };
    if exchange == "binance" {
        super::exchanges::binance::check_before_binance_rest()
            .map_err(|_| FundingError::LocalLimit)?;
    }
    // A slower public request may finish after a newer preflight. Order
    // the cache by request start so latency cannot extend a quote's TTL
    // or make the earlier request overwrite a newer valid result.
    let requested_at = now_ms();
    let response = http
        .get(url)
        .timeout(std::time::Duration::from_millis(FETCH_TIMEOUT_MS as u64))
        .send()
        .await?;
    if exchange == "binance" {
        super::exchanges::binance::record_binance_response(
            response.status().as_u16(), response.headers(),
        );
    }
    let v: Value = response.error_for_status()?.json().await?;
    let (timestamp, funding_rate) = match exchange {
        "binance" => {
            if v["symbol"].as_str() != Some(&symbol) {
                return Err(FundingError::SymbolMismatch);
            }
            // Verified against the live API (2026-12-15): `lastFundingRate`
            // tracks the current interval estimate and differs from the last
            // settled rate in /fapi/v1/fundingRate history. The name is
            // misleading; do not "fix" it to the settled value.
            (v["nextFundingTime"].as_i64(), rate(&v, "lastFundingRate"))
        }
        "gate" => {
            if v["name"].as_str() != Some(&symbol) {
                return Err(FundingError::SymbolMismatch);
            }
            (
                v["funding_next_apply"]
                    .as_i64()
                    .and_then(|x| x.checked_mul(1000)),
                rate(&v, "funding_rate"),
            )
        }
        "kucoin" => {
            if v["code"].as_str() != Some("200000") {
                return Err(FundingError::VenueRejected);
            }
            if v["data"]["symbol"].as_str() != Some(&symbol) {
                return Err(FundingError::SymbolMismatch);
            }
            // Absolute epoch milliseconds, not the countdown nextFundingRateTime.
            (
                v["data"]["nextFundingRateDateTime"].as_i64(),
                kucoin_current_cycle_rate(&v["data"]),
            )
        }
        _ => (None, None),
    };
    checked_funding(timestamp, funding_rate, requested_at, now_ms())
}

fn checked_funding(
    timestamp: Option<i64>,
    funding_rate: Option<f64>,
    requested_at: i64,
    received_at: i64,
) -> Result<FundingInfo, FundingError> {
    let next_ts = timestamp.ok_or(FundingError::MissingSchedule)?;
    let rate = funding_rate.ok_or(FundingError::MissingRate)?;
    let info = FundingInfo { rate, next_ts, fetched_at: requested_at };
    if valid_cached_timestamp(&info, received_at).is_none() {
        return Err(FundingError::StaleSchedule);
    }
    Ok(info)
}

// A public probe and a candidate preflight can miss the same cache entry.
// Compare and replace under one lock, returning the winning settlement.
fn store_fetched(
    entry: Entry<'_, String, FundingInfo>,
    fetched: FundingInfo,
    now: i64,
) -> Result<i64, FundingError> {
    let incoming = valid_cached_timestamp(&fetched, now);
    if let Entry::Occupied(current) = &entry {
        let cached = current.get();
        if incoming.is_none() || cached.fetched_at >= fetched.fetched_at {
            if let Some(timestamp) = valid_cached_timestamp(cached, now) {
                return Ok(timestamp);
            }
        }
    }
    let timestamp = incoming.ok_or(FundingError::StaleSchedule)?;
    entry.insert(fetched);
    Ok(timestamp)
}

fn prewarm_refresh_stamp(info: &FundingInfo, now: i64, retry_at: i64) -> Option<i64> {
    valid_cached_timestamp(info, now)?;
    // The final millisecond of the TTL is usable. A nearby settlement
    // alone does not warrant a refresh.
    (info.fetched_at.saturating_add(CACHE_TTL_MS) < retry_at).then_some(info.fetched_at)
}

/// A full preflight already owns this slot. Refresh an expiring observation
/// before the route's retry delay can strand a confirmed candidate.
pub(super) async fn prewarm_next(
    http: &Client,
    exchange: &str,
    pair: &str,
    ctx: &EngineContext,
    retry_at: i64,
) -> Result<i64, FundingError> {
    let refresh_stamp = ctx
        .funding_rates
        .get(&cache_key(exchange, pair))
        .and_then(|info| prewarm_refresh_stamp(info.value(), now_ms(), retry_at));
    next_with_refresh(http, exchange, pair, ctx, refresh_stamp).await
}

// A concurrent fresh result cancels the planned fetch. Keep a valid
// observation in place until its replacement succeeds.
fn reusable_timestamp(info: &FundingInfo, now: i64, refresh_stamp: Option<i64>) -> Option<i64> {
    valid_cached_timestamp(info, now).filter(|_| Some(info.fetched_at) != refresh_stamp)
}

async fn next_with_refresh(
    http: &Client,
    exchange: &str,
    pair: &str,
    ctx: &EngineContext,
    refresh_stamp: Option<i64>,
) -> Result<i64, FundingError> {
    let key = cache_key(exchange, pair);
    if let Some(timestamp) = ctx
        .funding_rates
        .get(&key)
        .and_then(|info| reusable_timestamp(info.value(), now_ms(), refresh_stamp))
    {
        return Ok(timestamp);
    }
    let info = fetch_next(http, exchange, pair).await?;
    let entry = ctx.funding_rates.entry(key);
    store_fetched(entry, info, now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_diagnostics_keep_only_categories_and_safe_identifiers() {
        assert_eq!(probe_pair("1000ABCUSDT"), "1000ABCUSDT");
        assert_eq!(probe_pair("ABC\nheader=USDT"), "invalid");
        assert_eq!(probe_venue("kucoin"), "kucoin");
        assert_eq!(probe_venue("https://example.invalid"), "unknown");
        assert_eq!(FundingError::http(429), FundingError::HttpLimit(429));
        assert_eq!(FundingError::http(418), FundingError::HttpLimit(418));
        assert_eq!(FundingError::http(503), FundingError::Http(503));
        let failure = |ts, rate| checked_funding(ts, rate, 100, 100).unwrap_err();
        assert_eq!(failure(None, Some(0.0)), FundingError::MissingSchedule);
        assert_eq!(failure(Some(101), None), FundingError::MissingRate);
        assert_eq!(failure(Some(100), Some(0.0)), FundingError::StaleSchedule);
        assert_eq!(failure(Some(86_400_101), Some(0.0)), FundingError::StaleSchedule);
    }

    #[test]
    fn slow_funding_response_cannot_renew_old_credit_or_reverse_newer_request() {
        let ctx = EngineContext::default();
        let key = cache_key("binance", "TESTLATENCYUSDT");
        let next = 250_000;
        let recent = checked_funding(Some(next), Some(0.0001), 11_000, 11_200).unwrap();
        let slow = checked_funding(Some(next), Some(0.008), 10_000, 12_900).unwrap();
        assert_eq!(valid_cached_timestamp(&slow, 40_000), Some(next));
        assert_eq!(valid_cached_timestamp(&slow, 40_001), None);
        assert_eq!(store_fetched(ctx.funding_rates.entry(key.clone()), recent, 11_200), Ok(next));
        assert_eq!(store_fetched(ctx.funding_rates.entry(key.clone()), slow, 12_900), Ok(next));
        assert_eq!(ctx.funding_rates.get(&key).unwrap().rate, 0.0001);
        for (start, end) in [(11_000, 10_999), (10_000, 40_001), (next - 5, next)] {
            assert_eq!(
                checked_funding(Some(next), Some(0.008), start, end).unwrap_err(),
                FundingError::StaleSchedule,
            );
        }
    }

    #[test]
    fn concurrent_probes_keep_and_return_the_newest_valid_observation() {
        let ctx = EngineContext::default();
        let key = cache_key("binance", "TUSDT");
        let store = |at, next_ts, rate, now| {
            let info = FundingInfo { fetched_at: at, next_ts, rate };
            store_fetched(ctx.funding_rates.entry(key.clone()), info, now)
        };
        assert_eq!(store(101, 500, 0.001, 101), Ok(500));
        // An older response finishing its write late must lose, even if its
        // settlement is later. Keep the existing observation on a tie.
        assert_eq!(store(100, 700, 0.002, 102), Ok(500));
        assert_eq!(store(101, 700, 0.002, 102), Ok(500));
        assert_eq!(ctx.funding_rates.get(&key).unwrap().rate, 0.001);
        assert_eq!(store(102, 400, 0.003, 103), Ok(400));
        assert_eq!(ctx.funding_rates.get(&key).unwrap().rate, 0.003);
        // After a clock rollback the cache may be dated in the future.
        assert_eq!(store(99, 600, 0.004, 99), Ok(600));
        // A future-dated write must not displace a still-valid cache either.
        assert_eq!(store(101, 800, 0.005, 100), Ok(600));
        assert_eq!(ctx.funding_rates.get(&key).unwrap().fetched_at, 99);
        // A rollback between receipt and insertion invalidates both here.
        assert_eq!(store(98, 800, 0.005, 97), Err(FundingError::StaleSchedule));
        assert_eq!(ctx.funding_rates.get(&key).unwrap().fetched_at, 99);
    }

    #[test]
    fn full_prewarm_refreshes_only_if_the_inclusive_ttl_ends_before_retry() {
        let now = 1_000_000;
        let retry_at = now + 5_000;
        let info = |remaining| FundingInfo {
            rate: 0.0,
            next_ts: now + 180_000,
            fetched_at: now - CACHE_TTL_MS + remaining,
        };
        for remaining in [-1, 0, 4_999, 5_000, 5_001] {
            let cached = info(remaining);
            let expected = (0..5_000).contains(&remaining).then_some(cached.fetched_at);
            assert_eq!(prewarm_refresh_stamp(&cached, now, retry_at), expected);
        }
        let expiring = info(300);
        assert_eq!(expiring.fetched_at, now - 29_700);
        assert_eq!(prewarm_refresh_stamp(&expiring, now, now - 1), None);
        assert_eq!(prewarm_refresh_stamp(&expiring, now, now + 300), None);
        let stamp = prewarm_refresh_stamp(&expiring, now, retry_at);
        assert_eq!(stamp, Some(expiring.fetched_at));
        assert_eq!(reusable_timestamp(&expiring, now, stamp), None);
        assert_eq!(valid_cached_timestamp(&expiring, now + 500), None);
        let replacement = FundingInfo { next_ts: now + 100, ..info(CACHE_TTL_MS) };
        assert_eq!(prewarm_refresh_stamp(&replacement, now, retry_at), None);
        assert_eq!(reusable_timestamp(&replacement, now, stamp), Some(now + 100));
    }

    #[tokio::test]
    async fn failed_full_prewarm_preserves_the_original_observation() {
        let http = Client::new();
        let ctx = EngineContext::default();
        // This venue fails locally before any HTTP request.
        let key = cache_key("unsupported", "TUSDT");
        let now = now_ms();
        let fetched_at = now - CACHE_TTL_MS + 4_999;
        ctx.funding_rates.insert(key.clone(), FundingInfo {
            rate: 0.001, next_ts: now + 180_000, fetched_at,
        });
        assert_eq!(
            prewarm_next(&http, "unsupported", "TUSDT", &ctx, now + 5_000).await,
            Err(FundingError::UnsupportedVenue)
        );
        let cached = ctx.funding_rates.get(&key).unwrap();
        assert_eq!(cached.fetched_at, fetched_at);
        assert_eq!(valid_cached_timestamp(&cached, now + 4_999), Some(now + 180_000));
        assert_eq!(valid_cached_timestamp(&cached, now + 5_000), None);
    }

    #[test]
    fn earliest_venue_controls_deadline_and_near_settlement_blocks_entry() {
        assert_eq!(deadline(600_000, 900_000, 0, 300_000), Some(540_000));
        assert_eq!(deadline(300_000, 900_000, 0, 300_000), None);
        assert_eq!(deadline(600, 900_000, 0, 300_000), None);
        assert_eq!(deadline(90_000_000, 95_000_000, 0, 300_000), None);
        // A long holding horizon widens the blackout: entering with only
        // minutes left would be market-closed immediately.
        assert_eq!(deadline(400_000, 900_000, 0, 600_000), None);
        assert_eq!(deadline(601_000, 900_000, 0, 600_000), Some(541_000));
    }

    #[test]
    fn capture_requires_synchronized_settlement_inside_holding_limit() {
        assert_eq!(
            capture_window(240_000, 240_030, 0, 300_000),
            Some((240_030, 270_030)),
        );
        assert_eq!(capture_window(240_000, 301_000, 0, 700_000), None);
        assert_eq!(capture_window(60_000, 60_000, 0, 700_000), None);
        assert_eq!(capture_window(300_001, 300_001, 0, 700_000), None);
        assert_eq!(capture_window(240_000, 240_000, 0, 240_000), None);
        // Zero means "no holding limit", not "capture disabled".
        assert_eq!(
            capture_window(240_000, 240_030, 0, 0),
            Some((240_030, 270_030)),
        );
    }

    #[test]
    fn public_rate_parser_rejects_nonfinite_and_implausible_values() {
        assert_eq!(rate(&serde_json::json!({"r":"-0.0025"}), "r"), Some(-0.0025));
        assert_eq!(rate(&serde_json::json!({"r":0.003}), "r"), Some(0.003));
        assert_eq!(rate(&serde_json::json!({"r":"NaN"}), "r"), None);
        assert_eq!(rate(&serde_json::json!({"r":0.2}), "r"), None);
        assert_eq!(
            kucoin_current_cycle_rate(
                &serde_json::json!({"period":1,"fundingFeeRate":-0.002})
            ),
            Some(-0.002),
        );
        assert_eq!(
            kucoin_current_cycle_rate(
                &serde_json::json!({"period":0,"fundingFeeRate":-0.002})
            ),
            Some(0.0),
        );
        assert_eq!(
            kucoin_current_cycle_rate(&serde_json::json!({"fundingFeeRate":-0.002})),
            None,
        );
    }

    #[test]
    fn snapshot_requires_two_valid_funding_rates_at_the_same_clock() {
        let ctx = EngineContext::default();
        let now = 500_000;
        let rate = |value, ts| FundingInfo { rate: value, next_ts: now + 90_000, fetched_at: ts };
        let snapshot = || FundingSnapshot::at(&ctx, now).pair("TUSDT", "binance", "kucoin");
        ctx.funding_rates.insert("binance:TUSDT".into(), rate(0.0002, now));
        assert_eq!(snapshot(), None);
        for bad in [
            rate(0.005, now - CACHE_TTL_MS - 1), rate(0.005, now + 1),
            rate(f64::NAN, now), rate(0.11, now),
            FundingInfo { next_ts: now, ..rate(0.005, now) },
        ] {
            ctx.funding_rates.insert("kucoin:TUSDT".into(), bad);
            assert_eq!(snapshot(), None);
        }
        ctx.funding_rates.insert("kucoin:TUSDT".into(), rate(-0.002, now - CACHE_TTL_MS));
        assert_eq!(snapshot(), Some((0.0002, -0.002)));
        let expired = || FundingSnapshot::at(&ctx, now).expired_watch("TUSDT", "binance", "kucoin");
        assert_eq!(expired(), None);
        ctx.funding_rates.insert("kucoin:TUSDT".into(), rate(-0.002, now - CACHE_TTL_MS - 1));
        assert_eq!(snapshot(), None);
        assert_eq!(expired(), Some((true, now + 90_000, now + 90_000)));
        for bad in [
            rate(-0.002, now - CAPTURE_SCHEDULE_REFRESH_MS),
            rate(-0.002, now + 1), rate(f64::NAN, now - CACHE_TTL_MS - 1),
            rate(0.0001, now - CACHE_TTL_MS - 1),
        ] {
            ctx.funding_rates.insert("kucoin:TUSDT".into(), bad);
            assert_eq!(expired(), None);
        }
    }

    #[test]
    fn cached_schedule_must_be_recent_and_in_the_future() {
        let now = 1_000_000;
        let valid = FundingInfo {
            rate: 0.0,
            next_ts: now + 600_000,
            fetched_at: now - CACHE_TTL_MS,
        };
        assert_eq!(valid_cached_timestamp(&valid, now), Some(now + 600_000));
        assert_eq!(
            valid_cached_timestamp(
                &FundingInfo {
                    fetched_at: now - CACHE_TTL_MS - 1,
                    ..valid.clone()
                },
                now,
            ),
            None
        );
        assert_eq!(
            valid_cached_timestamp(
                &FundingInfo {
                    next_ts: now,
                    ..valid
                },
                now,
            ),
            None
        );
    }

    #[test]
    fn unlimited_holding_time_keeps_nearby_funding_candidates_warm() {
        let ctx = EngineContext::default();
        let now = now_ms();
        for exchange in ["binance", "kucoin"] {
            ctx.funding_rates.insert(
                cache_key(exchange, "TESTUSDT"),
                FundingInfo {
                    rate: 0.002,
                    next_ts: now + 240_000,
                    fetched_at: now,
                },
            );
        }
        let watch = |hold, at| capture_watch(&ctx, "binance", "kucoin", "TESTUSDT", hold, at);
        assert_eq!(watch(0, now), CaptureWatch::Near);
        assert_eq!(watch(90_000, now), CaptureWatch::Idle);
        assert_eq!(watch(0, now + 31_000), CaptureWatch::Probe);
        assert_eq!(watch(0, now + 180_000), CaptureWatch::Idle);
        assert_eq!(watch(0, now + 240_000), CaptureWatch::Probe);
        ctx.funding_rates.get_mut("kucoin:TESTUSDT").unwrap().next_ts += 60_001;
        assert_eq!(watch(0, now + CACHE_TTL_MS), CaptureWatch::Idle);
        assert_eq!(watch(0, now + CACHE_TTL_MS + 1), CaptureWatch::Recheck);
    }

    #[test]
    fn a_changed_interval_needs_a_public_refresh_before_capture() {
        let ctx = EngineContext::default();
        let start = 1_000_000;
        let near = start + CAPTURE_MAX_LEAD_MS;
        let distant = near + 3_600_000;
        let set = |exchange: &str, next_ts, fetched_at| {
            ctx.funding_rates.insert(cache_key(exchange, "TESTUSDT"), FundingInfo {
                rate: 0.001, next_ts, fetched_at,
            });
        };
        let watch = |at| capture_watch(&ctx, "binance", "kucoin", "TESTUSDT", 0, at);
        for (first, second) in [("binance", "kucoin"), ("kucoin", "binance")] {
            set(first, near, start);
            set(second, distant, start);
            assert_eq!(watch(start + CACHE_TTL_MS), CaptureWatch::Idle);
            let at = start + CACHE_TTL_MS + 1;
            assert_eq!(watch(at), CaptureWatch::Recheck);
            assert!(capture_window(near, distant, at, 0).is_none());
            assert_eq!(watch(near - CAPTURE_MIN_LEAD_MS - 1), CaptureWatch::Recheck);
            assert_eq!(watch(near - CAPTURE_MIN_LEAD_MS), CaptureWatch::Idle);
            assert_eq!(watch(near), CaptureWatch::Probe);

            // A fresh conflicting leg has no reason to be requested again.
            set(second, distant, at);
            assert_eq!(watch(at), CaptureWatch::Idle);
            set(second, near, at);
            assert_eq!(watch(at), CaptureWatch::Probe, "first leg is still stale");
            set(first, near, at);
            assert_eq!(watch(at), CaptureWatch::Near);
        }
    }

    #[test]
    fn schedule_rechecks_respect_the_actual_window_without_prewarm_padding() {
        let ctx = EngineContext::default();
        let now = 1_000_000;
        let set = |exchange: &str, lead| {
            ctx.funding_rates.insert(cache_key(exchange, "TESTUSDT"), FundingInfo {
                rate: 0.001, next_ts: now + lead, fetched_at: now - CAPTURE_SCHEDULE_REFRESH_MS + 1,
            });
        };
        let watch = |hold| capture_watch(&ctx, "binance", "kucoin", "TESTUSDT", hold, now);
        set("kucoin", 3_600_000);
        set("binance", CAPTURE_MAX_LEAD_MS + 1);
        assert_eq!(watch(0), CaptureWatch::Idle);
        set("binance", CAPTURE_MAX_LEAD_MS);
        assert_eq!(watch(0), CaptureWatch::Recheck);
        assert_eq!(watch(CAPTURE_MAX_LEAD_MS + CAPTURE_EXIT_DELAY_MS - 1), CaptureWatch::Idle);
        assert_eq!(watch(CAPTURE_MAX_LEAD_MS + CAPTURE_EXIT_DELAY_MS), CaptureWatch::Recheck);
        set("binance", CAPTURE_MIN_LEAD_MS);
        assert_eq!(watch(0), CaptureWatch::Idle);
        set("kucoin", CAPTURE_MIN_LEAD_MS + CAPTURE_MAX_SETTLEMENT_SKEW_MS + 1);
        assert_eq!(watch(0), CaptureWatch::Recheck, "second payment alone is in the window");
        set("kucoin", CAPTURE_MIN_LEAD_MS + CAPTURE_MAX_SETTLEMENT_SKEW_MS);
        assert_eq!(watch(0), CaptureWatch::Idle, "no recheck at the inclusive skew limit");
    }

    #[test]
    fn distant_capture_only_wakes_for_periodic_schedule_refresh() {
        let ctx = EngineContext::default();
        let now = now_ms();
        for exchange in ["binance", "kucoin"] {
            ctx.funding_rates.insert(
                cache_key(exchange, "TESTUSDT"),
                FundingInfo {
                    rate: 0.002,
                    next_ts: now + 3_600_000,
                    fetched_at: now,
                },
            );
        }
        let watch = || capture_watch(&ctx, "binance", "kucoin", "TESTUSDT", 600_000, now);
        assert_eq!(watch(), CaptureWatch::Idle);
        for mut info in ctx.funding_rates.iter_mut() {
            info.fetched_at = now - CAPTURE_SCHEDULE_REFRESH_MS;
        }
        assert_eq!(watch(), CaptureWatch::Probe);
        ctx.funding_rates.get_mut("kucoin:TESTUSDT").unwrap().next_ts += 3_600_000;
        assert_eq!(watch(), CaptureWatch::Probe, "both distant schedules can change");
    }

    #[test]
    fn ordinary_probe_refreshes_both_legs_before_the_last_retry_cutoff() {
        let ctx = EngineContext::default();
        let route = ("TUSDT", "binance", "kucoin");
        let now = 1_000_000;
        let payment = now + 64_000;
        let set = |exchange, rate, fetched_at| {
            ctx.funding_rates.insert(cache_key(exchange, route.0), FundingInfo {
                rate, next_ts: payment, fetched_at,
            });
        };
        set("binance", 0.006, now - CACHE_TTL_MS - 1);
        set("kucoin", 0.0, now - CACHE_TTL_MS + 100);
        let watch = |at| capture_watch(&ctx, route.1, route.2, route.0, 600_000, at);
        assert_eq!(watch(now), CaptureWatch::Probe);
        let mut probes = ScheduleProbes::default();
        let _slot = probes.reserve_route(route, &ctx, now, false).unwrap();
        let (a, b) = early_refresh_stamps(&ctx, route, now, false);
        assert_eq!((a, b), (None, Some(now - CACHE_TTL_MS + 100)));
        for (exchange, refresh) in [(route.1, a), (route.2, b)] {
            let info = ctx.funding_rates.get(&cache_key(exchange, route.0)).unwrap();
            assert_eq!(reusable_timestamp(info.value(), now, refresh), None);
        }
        // The original KuCoin estimate remains usable to ordinary readers
        // until its own expiry, even if the early request fails.
        let old = ctx.funding_rates.get("kucoin:TUSDT").unwrap().value().clone();
        assert_eq!(reusable_timestamp(&old, now + 100, None), Some(payment));
        assert_eq!(reusable_timestamp(&old, now + 205, None), None);
        set("kucoin", 0.0, now + 120);
        set("binance", 0.006, now + 205);
        assert_eq!(watch(now + 210), CaptureWatch::Near);
        assert!(probes.reserve_route(route, &ctx, now + 3_999, false).is_none());
        assert_eq!(watch(now + 4_000), CaptureWatch::Idle);
    }

    #[test]
    fn early_refresh_respects_inclusive_ttl_and_reuses_concurrent_results() {
        let ctx = EngineContext::default();
        let now = 1_000_000;
        let set = |exchange, remaining| {
            ctx.funding_rates.insert(cache_key(exchange, "TUSDT"), FundingInfo {
                rate: 0.0, next_ts: now + 180_000, fetched_at: now - CACHE_TTL_MS + remaining,
            });
        };
        let route = ("TUSDT", "binance", "kucoin");
        let plan = || early_refresh_stamps(&ctx, route, now, false);
        set("kucoin", -1);
        for remaining in [-1, 0, FETCH_TIMEOUT_MS - 1, FETCH_TIMEOUT_MS, FETCH_TIMEOUT_MS + 1] {
            set("binance", remaining);
            let stamp = (0..FETCH_TIMEOUT_MS).contains(&remaining)
                .then_some(now - CACHE_TTL_MS + remaining);
            assert_eq!(plan(), (stamp, None));
            assert_eq!(early_refresh_stamps(&ctx, route, now, true), (None, None));
        }
        set("binance", 0);
        let (stamp, _) = plan();
        set("kucoin", 0);
        assert_eq!(plan(), (None, None), "no mandatory request");
        set("binance", CACHE_TTL_MS);
        let fresh = ctx.funding_rates.get("binance:TUSDT").unwrap();
        assert_eq!(reusable_timestamp(fresh.value(), now, stamp), Some(now + 180_000));
    }

    #[test]
    fn public_recheck_waits_for_both_rates_without_consuming_a_slot() {
        let now = 1_000_000;
        let ctx = EngineContext::default();
        let route = ("TUSDT", "binance", "kucoin");
        let set = |exchange, rate, at| {
            ctx.funding_rates.insert(cache_key(exchange, route.0), FundingInfo {
                rate, next_ts: now + CAPTURE_MAX_LEAD_MS, fetched_at: at,
            });
        };
        set("binance", 0.006, now - CACHE_TTL_MS - 100);
        set("kucoin", 0.0, now - CACHE_TTL_MS + 100);
        let snapshot = FundingSnapshot::at(&ctx, now);
        assert!(snapshot.expired_watch(route.0, route.1, route.2).is_some());
        assert!(snapshot.pair(route.0, route.1, route.2).is_none());
        let mut probes = ScheduleProbes::default();
        assert!(probes.reserve_route(route, &ctx, now, true).is_none());
        assert!(probes.reserve_route(route, &ctx, now + 100, true).is_none());
        assert!(probes.last_ms.is_none() && probes.attempts.is_empty());
        // A 205 ms response would have outlived the cached KuCoin rate.
        let retry = now + 101;
        assert!(probes.reserve_route(route, &ctx, retry, true).is_some());
        for exchange in [route.1, route.2] {
            let info = ctx.funding_rates.get(&cache_key(exchange, route.0)).unwrap();
            assert!(valid_cached_timestamp(info.value(), retry).is_none());
        }
        set("binance", 0.006, retry + 205);
        set("kucoin", 0.0, retry + 100);
        assert_eq!(FundingSnapshot::at(&ctx, retry + 210).pair(route.0, route.1, route.2),
            Some((0.006, 0.0)));
    }

    #[test]
    fn recheck_wait_is_bounded_by_timeout_and_capture_deadlines() {
        let now = 1_000_000;
        let ctx = EngineContext::default();
        let route = ("TUSDT", "kucoin", "binance");
        let allowed = |remaining, lead, age, recheck| {
            for (ex, fetched_at) in [(route.1, now - CACHE_TTL_MS + remaining), (route.2, now - age)] {
                ctx.funding_rates.insert(cache_key(ex, route.0), FundingInfo {
                    rate: 0.001, next_ts: now + lead, fetched_at,
                });
            }
            ScheduleProbes::default().reserve_route(route, &ctx, now, recheck).is_some()
        };
        let old = CACHE_TTL_MS + 1;
        assert!(allowed(FETCH_TIMEOUT_MS, CAPTURE_MAX_LEAD_MS, old, true));
        assert!(!allowed(FETCH_TIMEOUT_MS - 1, CAPTURE_MAX_LEAD_MS, old, true));
        assert!(allowed(0, CAPTURE_MAX_LEAD_MS, old, false), "ordinary probe must not wait");
        assert!(allowed(0, CAPTURE_MAX_LEAD_MS, CAPTURE_SCHEDULE_REFRESH_MS - 1, true));
        let lead = CAPTURE_MIN_LEAD_MS + FETCH_TIMEOUT_MS + 1;
        assert!(allowed(0, lead, old, true), "waiting would reach the exclusive cutoff");
        assert!(!allowed(0, lead + 1, old, true));
    }

    #[test]
    fn public_probes_bound_concurrency_and_skip_recent_failures() {
        let mut probes = ScheduleProbes::default();
        let a = probes.reserve("a".into(), 0, false).unwrap();
        assert!(probes.reserve("b".into(), 999, false).is_none());
        assert!(probes.reserve("a".into(), 1000, false).is_none());
        let _b = probes.reserve("b".into(), 1000, false).unwrap();
        assert!(probes.reserve("c".into(), 2000, false).is_none());
        drop(a);
        assert!(probes.reserve("c".into(), 2000, false).is_some());
        assert!(probes.reserve("a".into(), 5000, false).is_some());
    }

    #[test]
    fn rechecks_share_the_rate_limit_and_leave_one_slot_for_ordinary_probes() {
        let mut probes = ScheduleProbes::default();
        let recheck = probes.reserve("a".into(), 0, true).unwrap();
        assert!(probes.reserve("b".into(), 999, false).is_none());
        assert!(probes.reserve("b".into(), 1_000, true).is_none());
        let normal = probes.reserve("b".into(), 1_000, false).unwrap();
        drop(recheck);
        assert!(probes.reserve("c".into(), 2_000, true).is_none());
        drop(normal);
        assert!(probes.reserve("c".into(), 2_000, true).is_some());
        assert!(probes.reserve("d".into(), 2_999, true).is_none());
        assert!(probes.reserve("a".into(), 4_999, false).is_none());
        assert!(probes.reserve("a".into(), 5_000, false).is_some());
        assert!(probes.reserve("c".into(), 2_000 + CACHE_TTL_MS - 1, true).is_none());
        assert!(probes.reserve("c".into(), 2_000 + CACHE_TTL_MS, true).is_some());
    }
}
