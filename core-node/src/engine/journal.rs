//! SQLite is the authority for order ownership and progress, including across restarts.
use super::orders::{OrderObservation, OrderRequest, OrderState};
use dashmap::DashMap;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use shared::{TradeSignal, TradingSettings};
use std::sync::OnceLock;
use tokio_rusqlite::{params, Connection};

/// trade_id -> (last persisted ms, peak net percent since that write).
static MARK_TO_MARKET_THROTTLE: OnceLock<DashMap<i64, (i64, f64)>> = OnceLock::new();

pub(super) const DEFERRED_DETAIL: &str = "hot path performs no REST lookup or order replay";

pub const PAIR_LOSS_QUARANTINE_MS: i64 = 7 * 86_400_000;
pub const PAIR_LOSS_QUARANTINE_THRESHOLD: i64 = 2;
const ACCOUNTING_BLOCK_MS: i64 = 7 * 86_400_000;
/// Increment only when entry/exit risk semantics materially change. Historical
/// losses remain auditable, but cannot permanently quarantine a corrected
/// strategy before it has produced any outcome under the new rules.
pub const RISK_STRATEGY_REVISION: i64 = 6;

/// Account quotes used by this plan only, in the signal's A/B order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct EntryFee {
    pub profile_id: String,
    pub venue: String,
    pub pair: String,
    pub requested_ms: i64,
    pub rate: f64,
}

// A damaged optional estimate must not prevent recovery of a position.
fn read_entry_fees<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<[EntryFee; 2]>, D::Error> {
    let value = serde_json::Value::deserialize(de)?;
    Ok(serde_json::from_value(value).ok())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Plan {
    #[serde(default, deserialize_with = "read_entry_fees", skip_serializing_if = "Option::is_none")]
    pub(super) entry_fees: Option<[EntryFee; 2]>,
    #[serde(default)]
    pub funding_deadline_ms: Option<i64>,
    /// Settlement whose payment this trade is explicitly capturing. Ordinary
    /// EMA plans leave it empty and retain pre-settlement exit semantics.
    #[serde(default)]
    pub funding_settlement_ms: Option<i64>,
    /// Next settlement on each venue, including ordinary EMA entries.
    /// Legacy EMA has only a deadline and legacy captures only the later settlement.
    #[serde(default)]
    pub funding_settlements_ms: Option<[i64; 2]>,
    /// Rates observed immediately before entry, kept for audit. The ledger
    /// remains authoritative even if the quoted rate was zero.
    #[serde(default)]
    pub funding_rate_a: Option<f64>,
    #[serde(default)]
    pub funding_rate_b: Option<f64>,
    pub signal: TradeSignal,
    pub settings: TradingSettings,
}
#[derive(Clone, Debug)]
pub struct ManagedTrade {
    pub id: i64,
    pub state: String,
    pub reason: Option<String>,
    pub created_ms: i64,
    pub plan: Plan,
}
#[derive(Clone, Debug)]
pub struct JournalOrder {
    /// Time of the last persisted observation, zero for an unjournaled intent.
    pub updated_ms: i64,
    pub trade_id: i64,
    pub leg: String,
    pub exchange: String,
    pub request: OrderRequest,
    pub observation: OrderObservation,
}
type StoredOrder = (String, String, String, String, i64);
/// Conservative bounds on when the exchange completed the observed quantity.
/// A later fee-only observation must never move the fill across a settlement.
#[derive(Clone, Copy, Debug)]
pub(super) struct FillBounds {
    pub submitted_ms: i64,
    pub confirmed_ms: i64,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum EntryReservation<Owner = i64> {
    Reserved(Owner),
    DailyLossLimit(f64),
    PairLossQuarantine(i64),
    UnsettledAccounting(i64),
    MarketChanged(&'static str),
    Rejected,
}
#[derive(Clone)]
pub struct Journal {
    pub db: Connection,
}
impl Journal {
    pub async fn init(&self) -> anyhow::Result<()> {
        self.db.call(|c| {
            c.execute_batch("PRAGMA synchronous=FULL;
              PRAGMA busy_timeout=5000;
              CREATE TABLE IF NOT EXISTS execution_plans(trade_id INTEGER PRIMARY KEY, plan TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS execution_orders(client_id TEXT PRIMARY KEY, trade_id INTEGER NOT NULL,
                leg TEXT NOT NULL, exchange TEXT NOT NULL, request TEXT NOT NULL, observation TEXT NOT NULL,
                created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
              CREATE TABLE IF NOT EXISTS execution_observations(id INTEGER PRIMARY KEY, client_id TEXT NOT NULL,
                observed_ms INTEGER NOT NULL, observation TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS execution_events(id INTEGER PRIMARY KEY, client_id TEXT NOT NULL,
                trade_id INTEGER NOT NULL, event TEXT NOT NULL, at_ms INTEGER NOT NULL, detail TEXT);
              CREATE INDEX IF NOT EXISTS execution_events_trade ON execution_events(trade_id,at_ms);
              CREATE INDEX IF NOT EXISTS execution_orders_trade ON execution_orders(trade_id);
              CREATE INDEX IF NOT EXISTS execution_observations_client ON execution_observations(client_id,observed_ms);
              CREATE TABLE IF NOT EXISTS funding_events(exchange TEXT NOT NULL,event_id TEXT NOT NULL,trade_id INTEGER NOT NULL,time_ms INTEGER NOT NULL,cost REAL NOT NULL,PRIMARY KEY(exchange,event_id));
              CREATE TABLE IF NOT EXISTS reconciliation_alerts(key TEXT PRIMARY KEY, observed_ms INTEGER NOT NULL, detail TEXT NOT NULL);")?;
            let mut stmt=c.prepare("PRAGMA table_info(trades)")?;
            let cols=stmt.query_map([],|r|r.get::<_,String>(1))?.collect::<Result<Vec<_>,_>>()?;
            drop(stmt);
            for (name,ty) in [("accounting_status","TEXT DEFAULT 'LEGACY_UNVERIFIED'"),("opened_qty_a","REAL"),("opened_qty_b","REAL"),("closed_qty_a","REAL"),("closed_qty_b","REAL"),("manual_close_requested","INTEGER NOT NULL DEFAULT 0"),("peak_net_percent","REAL NOT NULL DEFAULT 0"),("last_accounting_check","INTEGER NOT NULL DEFAULT 0"),("accounting_error","TEXT"),("fee_a","REAL"),("fee_b","REAL"),("net_pnl_a","REAL"),("net_pnl_b","REAL"),("current_net_estimate","REAL"),("valuation_ms","INTEGER"),("strategy_revision","INTEGER NOT NULL DEFAULT 1")] {
                if !cols.iter().any(|x|x==name) { c.execute_batch(&format!("ALTER TABLE trades ADD COLUMN {name} {ty}"))?; }
            }
            Ok(())
        }).await?;
        Ok(())
    }
    /// Test-only reservation helper. Production uses
    /// [`Self::reserve_and_claim_entry`], which commits the risk checks,
    /// both order identities and the send intents in one transaction.
    #[cfg(test)]
    pub async fn reserve(&self, plan: Plan) -> anyhow::Result<Option<i64>> {
        let json = serde_json::to_string(&plan)?;
        let s = plan.signal;
        let now = super::utils::now_ms();
        let max = plan.settings.max_active_trades;
        let daily_limit = plan.settings.daily_loss_limit_usdt;
        let exposure_limit = plan.settings.max_total_exposure_usdt;
        // Rolling 24h instead of a UTC calendar day: a loss just before
        // midnight must not reset the budget at midnight.
        let loss_window_start = now - 86_400_000;
        let pair_loss_start = now - PAIR_LOSS_QUARANTINE_MS;
        Ok(self.db.call(move |c| {
            let tx=c.transaction()?;
            let blocked:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND (pair=? OR profile_id=?)",params![s.pair,s.profile_id],|r|r.get(0))?;
            let same:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND pair=?",[&s.pair],|r|r.get(0))?;
            let unresolved:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status IN ('ENTRY','RECONCILING','CLOSING')",[],|r|r.get(0))?;
            let active_exposure:f64=tx.query_row("SELECT COALESCE(SUM(volume),0) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND profile_id=?",[&s.profile_id],|r|r.get(0))?;
            let daily_pnl:f64=tx.query_row("SELECT COALESCE(SUM(pnl),0) FROM trades WHERE status='CLOSED' AND accounting_status='VERIFIED' AND profile_id=? AND exit_time>=?",params![s.profile_id,loss_window_start],|r|r.get(0))?;
            // Open positions can already be carrying a loss: reserve it so the
            // budget is not spent twice.
            let reserved_loss:f64=tx.query_row("SELECT COALESCE(SUM(MIN(COALESCE(current_net_estimate,0),0)),0) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND profile_id=?",[&s.profile_id],|r|r.get(0))?;
            let recent_pair_losses:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status='CLOSED' AND accounting_status='VERIFIED' AND pair=? AND pnl<0 AND exit_time>=? AND strategy_revision=?",params![s.pair,pair_loss_start,RISK_STRATEGY_REVISION],|r|r.get(0))?;
            let unsettled:i64=tx.query_row("SELECT COUNT(*) FROM trades t JOIN execution_plans p ON p.trade_id=t.id WHERE t.status='CLOSED' AND t.accounting_status!='VERIFIED' AND t.profile_id=? AND COALESCE(t.exit_time,t.entry_time)>?",params![s.profile_id, now - ACCOUNTING_BLOCK_MS],|r|r.get(0))?;
            let loss_blocked=daily_limit>0.0 && daily_pnl+reserved_loss<=-daily_limit;
            let pair_loss_blocked=recent_pair_losses>=PAIR_LOSS_QUARANTINE_THRESHOLD;
            let exposure_blocked=exposure_limit>0.0 && active_exposure+s.actual_vol_a_usd.max(s.actual_vol_b_usd)>exposure_limit+1e-9;
            if same>0 || blocked>=max || unresolved>0 || unsettled>0 || loss_blocked || pair_loss_blocked || exposure_blocked {return Ok(None);}
            tx.execute("INSERT INTO trades(pair,exchange_a,exchange_b,direction,volume,entry_price_a,entry_price_b,entry_spread,entry_time,status,profile_id,structural_spread,accounting_status,commission_cost,funding_cost,highest_spread_reached,strategy_revision) VALUES(?,?,?,?,?,0,0,?,?,'ENTRY',?,?,'PENDING',0,0,0,?)",params![s.pair,s.exchange_a,s.exchange_b,s.direction,s.actual_vol_a_usd.max(s.actual_vol_b_usd),s.spread,now,s.profile_id,s.structural_spread,RISK_STRATEGY_REVISION])?;
            let id=tx.last_insert_rowid();tx.execute("INSERT INTO execution_plans(trade_id,plan) VALUES(?,?)",params![id,json])?;
            tx.commit()?;Ok(Some(id))
        }).await?)
    }
    #[cfg(test)]
    pub async fn reserve_and_prepare_entry(&self, plan: Plan, orders: &[JournalOrder]) -> anyhow::Result<EntryReservation> {
        self.reserve_and_claim_entry(plan, orders, Self::test_entry_check, Some).await
    }
    #[cfg(test)]
    fn test_entry_check(s: &TradeSignal, _: &TradingSettings) -> Result<(i64, String, f64), &'static str> {
        Ok((super::utils::now_ms(), r#"{"vwap_a":1.0,"vwap_b":1.1}"#.into(),
            s.actual_vol_a_usd.max(s.actual_vol_b_usd)))
    }
    /// Validate both legs against local market data after staging the writes.
    /// The callback returns the check time, JSON and largest one-leg
    /// notional across VWAP and IOC prices for the exact books it used.
    /// Commit the pair's check and both send intents before returning the owner.
    pub async fn reserve_and_claim_entry<Owner: Send + 'static>(
        &self,
        plan: Plan,
        orders: &[JournalOrder],
        validate: impl FnOnce(&TradeSignal, &TradingSettings) -> Result<(i64, String, f64), &'static str> + Send + 'static,
        claim: impl FnOnce(i64) -> Option<Owner> + Send + 'static,
    ) -> anyhow::Result<EntryReservation<Owner>> {
        if orders.len() != 2 { anyhow::bail!("Entry reservation requires exactly two orders"); }
        let signal = &plan.signal;
        let mut seen_a = false;
        let mut seen_b = false;
        let mut client_ids = std::collections::HashSet::new();
        let mut encoded = Vec::with_capacity(2);
        for order in orders {
            order.request.validate().map_err(anyhow::Error::msg)?;
            let expected_exchange = match order.leg.as_str() {
                "A" if !seen_a => { seen_a = true; &signal.exchange_a }
                "B" if !seen_b => { seen_b = true; &signal.exchange_b }
                _ => anyhow::bail!("Entry reservation requires distinct A and B legs"),
            };
            if order.trade_id != 0 || order.exchange != *expected_exchange
                || order.request.pair != signal.pair || order.request.reduce_only
                || order.observation.state != OrderState::Unknown
                || order.observation.order_id.is_some() || order.observation.filled_quantity != 0.0
                || order.observation.average_price.is_some() || order.observation.fee.is_some()
                || !client_ids.insert(order.request.client_id.clone()) {
                anyhow::bail!("Entry order does not match its execution plan");
            }
            encoded.push((order.request.client_id.clone(), order.leg.clone(), order.exchange.clone(),
                serde_json::to_string(&order.request)?, serde_json::to_string(&order.observation)?));
        }
        if !seen_a || !seen_b { anyhow::bail!("Entry reservation requires A and B legs"); }

        let plan_json = serde_json::to_string(&plan)?;
        let s = plan.signal;
        let settings = plan.settings;
        let now = super::utils::now_ms();
        let max = settings.max_active_trades;
        let daily_limit = settings.daily_loss_limit_usdt;
        let exposure_limit = settings.max_total_exposure_usdt;
        // Rolling 24h instead of a UTC calendar day: a loss just before
        // midnight must not reset the budget at midnight.
        let loss_window_start = now - 86_400_000;
        let pair_loss_start = now - PAIR_LOSS_QUARANTINE_MS;
        // Old unresolved rows still get reconciled, but only recent ones block entry.
        let accounting_horizon_start = now - ACCOUNTING_BLOCK_MS;
        Ok(self.db.call(move |connection| {
            let tx=connection.transaction()?;
            let blocked:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND (pair=? OR profile_id=?)",params![s.pair,s.profile_id],|r|r.get(0))?;
            let same:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND pair=?",[&s.pair],|r|r.get(0))?;
            let unresolved:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status IN ('ENTRY','RECONCILING','CLOSING')",[],|r|r.get(0))?;
            let active_exposure:f64=tx.query_row("SELECT COALESCE(SUM(volume),0) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND profile_id=?",[&s.profile_id],|r|r.get(0))?;
            let daily_pnl:f64=tx.query_row("SELECT COALESCE(SUM(pnl),0) FROM trades WHERE status='CLOSED' AND accounting_status='VERIFIED' AND profile_id=? AND exit_time>=?",params![s.profile_id,loss_window_start],|r|r.get(0))?;
            // Open positions can already be carrying a loss: reserve it so the
            // budget is not spent twice.
            let reserved_loss:f64=tx.query_row("SELECT COALESCE(SUM(MIN(COALESCE(current_net_estimate,0),0)),0) FROM trades WHERE status NOT IN ('CLOSED','CANCELLED') AND profile_id=?",[&s.profile_id],|r|r.get(0))?;
            let recent_pair_losses:i64=tx.query_row("SELECT COUNT(*) FROM trades WHERE status='CLOSED' AND accounting_status='VERIFIED' AND pair=? AND pnl<0 AND exit_time>=? AND strategy_revision=?",params![s.pair,pair_loss_start,RISK_STRATEGY_REVISION],|r|r.get(0))?;
            let unsettled:i64=tx.query_row("SELECT COUNT(*) FROM trades t JOIN execution_plans p ON p.trade_id=t.id WHERE t.status='CLOSED' AND t.accounting_status!='VERIFIED' AND t.profile_id=? AND COALESCE(t.exit_time,t.entry_time)>?",params![s.profile_id,accounting_horizon_start],|r|r.get(0))?;
            let abandoned:i64=tx.query_row("SELECT COUNT(*) FROM trades t JOIN execution_plans p ON p.trade_id=t.id WHERE t.status='CLOSED' AND t.accounting_status!='VERIFIED' AND t.profile_id=? AND COALESCE(t.exit_time,t.entry_time)<=?",params![s.profile_id,accounting_horizon_start],|r|r.get(0))?;
            if abandoned>0 {
                static LAST_WARN: std::sync::atomic::AtomicI64=std::sync::atomic::AtomicI64::new(0);
                let last=LAST_WARN.load(std::sync::atomic::Ordering::Relaxed);
                if now-last>3_600_000 && LAST_WARN.compare_exchange(last,now,std::sync::atomic::Ordering::AcqRel,std::sync::atomic::Ordering::Relaxed).is_ok() {
                    tracing::warn!("[journal] {} closed trade(s) for profile {} exceeded the 7-day accounting horizon; they no longer block entries but their PnL stays unverified",abandoned,s.profile_id);
                }
            }
            if daily_limit>0.0 && daily_pnl+reserved_loss<=-daily_limit { return Ok(EntryReservation::DailyLossLimit(daily_pnl+reserved_loss)); }
            if recent_pair_losses>=PAIR_LOSS_QUARANTINE_THRESHOLD { return Ok(EntryReservation::PairLossQuarantine(recent_pair_losses)); }
            let reserved = s.actual_vol_a_usd.max(s.actual_vol_b_usd);
            let exceeds_limit = |volume: f64| {
                !volume.is_finite() || volume <= 0.0
                    || (exposure_limit > 0.0 && active_exposure + volume > exposure_limit + 1e-9)
            };
            if unsettled>0 { return Ok(EntryReservation::UnsettledAccounting(unsettled)); }
            if same>0 || blocked>=max || unresolved>0 || exceeds_limit(reserved) { return Ok(EntryReservation::Rejected); }
            tx.execute("INSERT INTO trades(pair,exchange_a,exchange_b,direction,volume,entry_price_a,entry_price_b,entry_spread,entry_time,status,profile_id,structural_spread,accounting_status,commission_cost,funding_cost,highest_spread_reached,strategy_revision) VALUES(?,?,?,?,?,0,0,?,?,'ENTRY',?,?,'PENDING',0,0,0,?)",params![s.pair,s.exchange_a,s.exchange_b,s.direction,reserved,s.spread,now,s.profile_id,s.structural_spread,RISK_STRATEGY_REVISION])?;
            let id=tx.last_insert_rowid();
            tx.execute("INSERT INTO execution_plans(trade_id,plan) VALUES(?,?)",params![id,plan_json])?;
            for (client_id,leg,exchange,request,observation) in &encoded {
                tx.execute("INSERT INTO execution_orders(client_id,trade_id,leg,exchange,request,observation,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?)",params![client_id,id,leg,exchange,request,observation,now,now])?;
            }
            // Non-null SEND_STARTED details describe exits in existing reports.
            let first = &encoded[0].0;
            let second = &encoded[1].0;
            let client_a = if encoded[0].1 == "A" { first } else { second };
            if tx.execute(
                "INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail)
                 VALUES(?1,?3,'SEND_STARTED',?4,NULL),(?2,?3,'SEND_STARTED',?4,NULL)",
                params![first, second, id, now],
            )? != 2 {
                return Err(tokio_rusqlite::Error::Other("Missing entry send intent".into()));
            }
            let mut checked = tx.prepare_cached(
                "INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail)
                 VALUES(?,?,'ENTRY_CHECKED',?,?)",
            )?;
            let (checked_ms, detail_json, final_exposure) = match validate(&s, &settings) {
                Ok(check) => check,
                Err(reason) => {
                    drop(checked);
                    tx.rollback()?;
                    return Ok(EntryReservation::MarketChanged(reason));
                }
            };
            // active_exposure predates this transaction's new trade. Do not
            // count the staged reservation twice or shrink it on repricing.
            if exceeds_limit(final_exposure) {
                drop(checked);
                tx.rollback()?;
                return Ok(EntryReservation::MarketChanged("rejected_commit_exposure"));
            }
            if final_exposure > reserved
                && tx.execute("UPDATE trades SET volume=? WHERE id=? AND status='ENTRY'",
                    params![final_exposure, id])? != 1
            {
                return Err(tokio_rusqlite::Error::Other("Missing entry reservation".into()));
            }
            // Return the RAII guard through the SQLite worker's reply. A failed
            // commit or a dropped receiver releases it without an order replay.
            let owner = claim(id).ok_or_else(|| tokio_rusqlite::Error::Other(
                "New trade already has an execution owner".into()
            ))?;
            if checked.execute(params![client_a, id, checked_ms, detail_json])? != 1 {
                return Err(tokio_rusqlite::Error::Other("Missing entry check".into()));
            }
            drop(checked);
            tx.commit()?;
            Ok(EntryReservation::Reserved(owner))
        }).await?)
    }
    /// Advisory snapshot for candidate selection. Reservation still counts losses
    /// inside its transaction, across all profiles and including archived trades.
    pub async fn pair_loss_quarantines(
        &self,
        now: i64,
    ) -> anyhow::Result<std::collections::HashMap<String, i64>> {
        let since = now.saturating_sub(PAIR_LOSS_QUARANTINE_MS);
        Ok(self.db.call(move |c| {
            let mut stmt = c.prepare(
                "SELECT pair, exit_time FROM (
                    SELECT pair, exit_time,
                           ROW_NUMBER() OVER (PARTITION BY pair ORDER BY exit_time DESC, id DESC) AS loss_rank
                    FROM trades
                    WHERE status='CLOSED' AND accounting_status='VERIFIED' AND pnl<0
                      AND exit_time>=? AND strategy_revision=?
                 ) WHERE loss_rank=?",
            )?;
            let mut rows = stmt.query(params![
                since, RISK_STRATEGY_REVISION, PAIR_LOSS_QUARANTINE_THRESHOLD
            ])?;
            let mut deadlines = std::collections::HashMap::new();
            while let Some(row) = rows.next()? {
                let at: i64 = row.get(1)?;
                // The threshold loss still counts at exactly seven days.
                let until = at.saturating_add(PAIR_LOSS_QUARANTINE_MS).saturating_add(1);
                deadlines.insert(row.get::<_, String>(0)?, until);
            }
            Ok(deadlines)
        }).await?)
    }

    #[cfg(test)]
    pub async fn recent_verified_pair_losses(&self, pair: &str) -> anyhow::Result<i64> {
        let pair = pair.to_string();
        let since = super::utils::now_ms() - PAIR_LOSS_QUARANTINE_MS;
        Ok(self.db.call(move |c| {
            c.query_row("SELECT COUNT(*) FROM trades WHERE status='CLOSED' AND accounting_status='VERIFIED' AND pair=? AND pnl<0 AND exit_time>=? AND strategy_revision=?",params![pair,since,RISK_STRATEGY_REVISION],|r|r.get(0)).map_err(Into::into)
        }).await?)
    }
    pub async fn active(&self) -> anyhow::Result<Vec<ManagedTrade>> {
        let rows=self.db.call(|c| {
            let mut s = c.prepare(
                "SELECT t.id,t.status,t.close_reason,t.entry_time,p.plan,
                        t.profile_id,t.pair,t.exchange_a,t.exchange_b
                 FROM trades t JOIN execution_plans p ON p.trade_id=t.id
                 WHERE t.status NOT IN ('CLOSED','CANCELLED') ORDER BY t.id"
            )?;
            let rows = s.query_map([], |r| Ok((
                r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?,
                r.get::<_, i64>(3)?, r.get::<_, String>(4)?, r.get::<_, Option<String>>(5)?,
                r.get::<_, String>(6)?, r.get::<_, String>(7)?, r.get::<_, String>(8)?,
            )))?.collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }).await?;
        rows.into_iter()
            .map(|(id, state, reason, created_ms, p, profile, pair, a, b)| {
                let mut plan: Plan = serde_json::from_str(&p)?;
                let signal = &plan.signal;
                if profile.as_deref() != Some(signal.profile_id.as_str())
                    || pair != signal.pair || a != signal.exchange_a || b != signal.exchange_b
                {
                    plan.entry_fees = None;
                }
                Ok(ManagedTrade {
                    id,
                    state,
                    reason,
                    created_ms,
                    plan,
                })
            })
            .collect()
    }
    // Insertion order survives equal timestamps and a wall-clock rollback.
    pub async fn orders(&self, id: i64) -> anyhow::Result<Vec<JournalOrder>> {
        let rows=self.db.call(move |c| {
            let mut s=c.prepare("SELECT leg,exchange,request,observation,updated_ms FROM execution_orders WHERE trade_id=? ORDER BY rowid")?;
            let rows=s.query_map([id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,i64>(4)?)))?.collect::<Result<Vec<_>,_>>()?;Ok(rows)
        }).await?;
        Self::decode_orders(id, rows)
    }

    /// Validate the supervisor snapshot in the same read as its orders.
    /// LEFT JOIN preserves a current trade with no intents (Some(empty)).
    pub(super) async fn supervisor_orders(
        &self,
        trade: &ManagedTrade,
    ) -> anyhow::Result<Option<Vec<JournalOrder>>> {
        let (id, state, reason) = (trade.id, trade.state.clone(), trade.reason.clone());
        let rows = self
            .db
            .call(move |c| {
                let mut statement = c.prepare(
                    "SELECT o.leg,o.exchange,o.request,o.observation,o.updated_ms
                 FROM trades t LEFT JOIN execution_orders o ON o.trade_id=t.id
                 WHERE t.id=? AND t.status=? AND t.close_reason IS ?
                   AND t.status NOT IN ('CLOSED','CANCELLED')
                 ORDER BY o.rowid",
                )?;
                let mut rows = statement.query(params![id, state, reason])?;
                let mut result: Option<Vec<StoredOrder>> = None;
                while let Some(row) = rows.next()? {
                    let orders = result.get_or_insert_with(Vec::new);
                    if let Some(leg) = row.get::<_, Option<String>>(0)? {
                        orders.push((leg, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?));
                    }
                }
                Ok(result)
            })
            .await?;
        rows.map(|rows| Self::decode_orders(id, rows)).transpose()
    }

    fn decode_orders(id: i64, rows: Vec<StoredOrder>) -> anyhow::Result<Vec<JournalOrder>> {
        rows.into_iter()
            .map(|(leg, exchange, r, o, updated_ms)| {
                Ok(JournalOrder {
                    updated_ms,
                    trade_id: id,
                    leg,
                    exchange,
                    request: serde_json::from_str(&r)?,
                    observation: serde_json::from_str(&o)?,
                })
            })
            .collect()
    }
    /// Fetch only for closed captures, off the trading path. A closed projection
    /// is an upper bound when a legacy order has no per-fill observation.
    pub(super) async fn funding_bounds(
        &self,
        id: i64,
        end_ms: i64,
    ) -> anyhow::Result<(std::collections::HashMap<String, FillBounds>, Option<i64>)> {
        Ok(self.db.call(move |c| {
            let mut stmt = c.prepare(
                "SELECT o.client_id,o.created_ms,
                        (SELECT MIN(h.observed_ms) FROM execution_observations h
                         WHERE h.client_id=o.client_id
                           AND json_extract(h.observation,'$.filled_quantity')
                               = json_extract(o.observation,'$.filled_quantity'))
                 FROM execution_orders o WHERE o.trade_id=?
                   AND json_extract(o.observation,'$.filled_quantity')>0"
            )?;
            let bounds = stmt.query_map([id], |r| {
                let observed_ms: Option<i64> = r.get(2)?;
                Ok((r.get::<_, String>(0)?, FillBounds {
                    submitted_ms: r.get(1)?,
                    // A larger quantity first observed after the close makes
                    // the projected exit time suspect. Do not mask it here.
                    confirmed_ms: observed_ms.unwrap_or(end_ms),
                }))
            })?.collect::<Result<std::collections::HashMap<_, _>, _>>()?;
            // Do not search delayed postings across the next owner of this pair.
            let next: Option<i64> = c.query_row(
                "SELECT MIN(n.entry_time) FROM trades t JOIN trades n ON n.pair=t.pair
                 WHERE t.id=? AND n.id!=t.id AND n.entry_time>=t.entry_time AND n.status!='CANCELLED'",
                [id], |r| r.get(0)
            )?;
            Ok((bounds, next))
        }).await?)
    }

    #[cfg(test)]
    pub async fn prepare(&self, o: &JournalOrder) -> anyhow::Result<()> {
        o.request.validate().map_err(anyhow::Error::msg)?;
        let o = o.clone();
        let r = serde_json::to_string(&o.request)?;
        let ob = serde_json::to_string(&o.observation)?;
        let now = super::utils::now_ms();
        self.db.call(move |c| {c.execute("INSERT INTO execution_orders(client_id,trade_id,leg,exchange,request,observation,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?)",params![o.request.client_id,o.trade_id,o.leg,o.exchange,r,ob,now,now])?;Ok(())}).await?;
        Ok(())
    }
    /// Durably reserve every order identity and its send intent in one FULL
    /// synchronous transaction before dispatching either exit. A crash or
    /// duplicate identity must never leave a partially prepared batch.
    pub async fn prepare_batch_for_send(
        &self,
        orders: &[JournalOrder],
        detail: Option<String>,
    ) -> anyhow::Result<()> {
        if orders.is_empty() {
            anyhow::bail!("Cannot prepare an empty order batch");
        }
        let mut encoded = Vec::with_capacity(orders.len());
        for order in orders {
            order.request.validate().map_err(anyhow::Error::msg)?;
            encoded.push((
                order.request.client_id.clone(),
                order.trade_id,
                order.leg.clone(),
                order.exchange.clone(),
                serde_json::to_string(&order.request)?,
                serde_json::to_string(&order.observation)?,
            ));
        }
        let now = super::utils::now_ms();
        self.db
            .call(move |connection| {
                let transaction = connection.transaction()?;
                for (client_id, trade_id, leg, exchange, request, observation) in encoded {
                    transaction.execute(
                        "INSERT INTO execution_orders(client_id,trade_id,leg,exchange,request,observation,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?)",
                        params![client_id,trade_id,leg,exchange,request,observation,now,now],
                    )?;
                    transaction.execute(
                        "INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail) VALUES(?,?,'SEND_STARTED',?,?)",
                        params![client_id,trade_id,now,detail],
                    )?;
                }
                transaction.commit()?;
                Ok(())
            })
            .await?;
        Ok(())
    }
    pub async fn observe(&self, o: &JournalOrder, obs: OrderObservation) -> anyhow::Result<()> {
        self.record_observation(o, obs, None).await
    }

    pub async fn observe_submission(
        &self,
        o: &JournalOrder,
        obs: OrderObservation,
        submit_us: u128,
    ) -> anyhow::Result<()> {
        let detail = format!("state={:?};filled={};submit_us={submit_us}", obs.state, obs.filled_quantity);
        self.record_observation(o, obs, Some(detail)).await
    }

    async fn record_observation(
        &self,
        o: &JournalOrder,
        obs: OrderObservation,
        submission: Option<String>,
    ) -> anyhow::Result<()> {
        obs.validate(&o.request).map_err(anyhow::Error::msg)?;
        let id = o.request.client_id.clone();
        let trade_id = o.trade_id;
        let encoded = serde_json::to_string(&obs)?;
        let now = super::utils::now_ms();
        self.db.call(move |c| {
            let receipt = |tx: &rusqlite::Transaction<'_>| -> Result<(), tokio_rusqlite::Error> {
                let old: String = tx.query_row(
                    "SELECT observation FROM execution_orders WHERE client_id=? AND trade_id=?",
                    params![id, trade_id], |r| r.get(0),
                )?;
                let prev: OrderObservation = serde_json::from_str(&old)
                    .map_err(|e| tokio_rusqlite::Error::Other(Box::new(e)))?;
                // Reconciliation and recovery may see the same receipt twice.
                if obs == prev {
                    return Ok(());
                }
                // Late fills after cancellation still count toward exposure.
                if obs.filled_quantity + 1e-10 < prev.filled_quantity
                    || (prev.order_id.is_some() && obs.order_id != prev.order_id)
                    || (prev.state.terminal() && !obs.state.terminal())
                {
                    return Err(tokio_rusqlite::Error::Other("Regressive execution update".into()));
                }
                tx.execute(
                    "UPDATE execution_orders SET observation=?,updated_ms=? WHERE client_id=?",
                    params![encoded, now, id],
                )?;
                tx.execute(
                    "INSERT INTO execution_observations(client_id,observed_ms,observation) VALUES(?,?,?)",
                    params![id, now, encoded],
                )?;
                Ok(())
            };

            // Acquire the writer before reading. A concurrent manual close
            // can otherwise commit between SELECT and UPDATE in WAL mode
            // and invalidate the read snapshot (SQLITE_BUSY_SNAPSHOT).
            let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            receipt(&tx)?;
            let Some(detail) = submission else {
                tx.commit()?;
                return Ok(());
            };
            // Keep one FULL commit per acknowledged leg. The transaction is
            // consumed here, including on rollback, before any recovery write.
            let finish = |tx: rusqlite::Transaction<'_>| -> Result<(), tokio_rusqlite::Error> {
                tx.execute(
                    "INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail)
                     VALUES(?,?,'SUBMIT_RETURNED',?,?)",
                    params![id, trade_id, now, detail],
                )?;
                if !obs.state.terminal() {
                    tx.execute(
                        "INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail)
                         VALUES(?,?,'RECONCILIATION_DEFERRED',?,?)",
                        params![id, trade_id, now, DEFERRED_DETAIL],
                    )?;
                }
                tx.commit()?;
                Ok(())
            };
            if let Err(error) = finish(tx) {
                // An audit failure must not erase a known fill or a definite
                // rejection. Re-read under the original identity and clock,
                // save only the receipt, and still fail the dispatch.
                let recovery = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                receipt(&recovery)?;
                recovery.commit()?;
                return Err(error);
            }
            Ok(())
        }).await?;
        Ok(())
    }
    pub async fn execution_event(&self, trade_id: i64, client_id: &str, event: &str, detail: Option<String>) -> anyhow::Result<()> {
        let client_id = client_id.to_string();
        let event = event.to_string();
        let at_ms = super::utils::now_ms();
        self.db.call(move |c| {
            c.execute("INSERT INTO execution_events(client_id,trade_id,event,at_ms,detail) VALUES(?,?,?,?,?)",params![client_id,trade_id,event,at_ms,detail])?;
            Ok(())
        }).await?;
        Ok(())
    }
    pub async fn state(&self, id: i64, state: &str, reason: &str) -> anyhow::Result<()> {
        let (state, reason) = (state.to_string(), reason.to_string());
        self.db.call(move |c|{c.execute("UPDATE trades SET status=?,close_reason=?,close_error=NULL WHERE id=? AND status NOT IN ('CLOSED','CANCELLED')",params![state,reason,id])?;Ok(())}).await?;
        Ok(())
    }
    /// Match the active accounting veto in reserve_and_claim_entry.
    pub async fn accounting_blocks(&self) -> anyhow::Result<Vec<serde_json::Value>> {
        let since = super::utils::now_ms() - ACCOUNTING_BLOCK_MS;
        let rows = self.db.call(move |c| {
            let mut stmt = c.prepare(
                "SELECT t.profile_id,t.id,t.accounting_status,COALESCE(t.exit_time,t.entry_time)
                 FROM trades t JOIN execution_plans p ON p.trade_id=t.id
                 WHERE t.status='CLOSED' AND t.accounting_status!='VERIFIED'
                   AND COALESCE(t.exit_time,t.entry_time)>?
                 ORDER BY t.profile_id,t.id"
            )?;
            let rows = stmt.query_map([since], |r| {
                Ok(serde_json::json!({
                    "profile_id": r.get::<_, String>(0)?,
                    "trade_id": r.get::<_, i64>(1)?,
                    "accounting_status": r.get::<_, String>(2)?,
                    "blocked_until_ms": r.get::<_, i64>(3)?.saturating_add(ACCOUNTING_BLOCK_MS),
                }))
            })?.collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }).await?;
        Ok(rows)
    }
    pub async fn accounting_due(&self) -> anyhow::Result<Vec<(ManagedTrade, i64)>> {
        let now = super::utils::now_ms();
        let rows=self.db.call(move |c| {
            let mut stmt=c.prepare("SELECT t.id,t.close_reason,t.entry_time,t.exit_time,p.plan FROM trades t JOIN execution_plans p ON p.trade_id=t.id WHERE t.status='CLOSED' AND t.exit_time<? AND (t.accounting_status!='VERIFIED' OR t.exit_time>?) AND t.last_accounting_check<? ORDER BY t.last_accounting_check,t.id LIMIT 10")?;
            let rows=stmt.query_map(params![now-60_000,now-7*86_400_000,now-300_000],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?,r.get::<_,String>(4)?)))?.collect::<Result<Vec<_>,_>>()?;Ok(rows)
        }).await?;
        rows.into_iter()
            .map(|(id, reason, created_ms, end, plan)| {
                Ok((
                    ManagedTrade {
                        id,
                        state: "CLOSED".into(),
                        reason,
                        created_ms,
                        plan: serde_json::from_str(&plan)?,
                    },
                    end,
                ))
            })
            .collect()
    }
    pub async fn accounting_attempt(&self, id: i64, error: Option<String>) -> anyhow::Result<()> {
        let now = super::utils::now_ms();
        self.db
            .call(move |c| {
                c.execute(
                    "UPDATE trades SET last_accounting_check=?,accounting_error=? WHERE id=?",
                    params![now, error, id],
                )?;
                Ok(())
            })
            .await?;
        Ok(())
    }
    pub async fn settle(
        &self,
        id: i64,
        events: Vec<(String, super::orders::FundingEvent)>,
    ) -> anyhow::Result<()> {
        let mut unique = std::collections::BTreeMap::new();
        for (ex, e) in events {
            if e.id.is_empty() || !e.cost.is_finite() {
                anyhow::bail!("Invalid funding evidence");
            }
            if let Some(previous) = unique.insert((ex, e.id.clone()), (e.time_ms, e.cost)) {
                if previous != (e.time_ms, e.cost) {
                    anyhow::bail!("Conflicting funding event");
                }
            }
        }
        self.db.call(move |c| {
            let tx=c.transaction()?;
            for ((ex,event_id),(time_ms,cost)) in &unique {
                let owner=tx.query_row("SELECT trade_id FROM funding_events WHERE exchange=? AND event_id=?",params![ex,event_id],|r|r.get::<_,i64>(0));
                match owner {Ok(other) if other!=id=>return Err(tokio_rusqlite::Error::Other("Funding already belongs to another trade".into())),Err(rusqlite::Error::QueryReturnedNoRows)|Ok(_)=>{},Err(e)=>return Err(e.into())}
                tx.execute("INSERT INTO funding_events(exchange,event_id,trade_id,time_ms,cost) VALUES(?,?,?,?,?) ON CONFLICT(exchange,event_id) DO UPDATE SET cost=excluded.cost,time_ms=excluded.time_ms",params![ex,event_id,id,time_ms,cost])?;
            }
            let (exa,exb):(String,String)=tx.query_row("SELECT exchange_a,exchange_b FROM trades WHERE id=?",[id],|r|Ok((r.get(0)?,r.get(1)?)))?;
            // Sum every event ever attributed to this trade, not only the ones
            // the exchange returned in this response. A retention window or a
            // temporarily partial page must not invalidate durable evidence.
            let funding:f64=tx.query_row("SELECT COALESCE(SUM(cost),0) FROM funding_events WHERE trade_id=?",[id],|r|r.get(0))?;
            let fa:f64=tx.query_row("SELECT COALESCE(SUM(cost),0) FROM funding_events WHERE trade_id=? AND exchange=?",params![id,exa],|r|r.get(0))?;
            let fb:f64=tx.query_row("SELECT COALESCE(SUM(cost),0) FROM funding_events WHERE trade_id=? AND exchange=?",params![id,exb],|r|r.get(0))?;
            // Re-settling an already VERIFIED trade is idempotent: settlement
            // re-projects first, and projection now preserves a verified PnL.
            // FEES_PENDING stays excluded because its commission is incomplete.
            let updated=tx.execute("UPDATE trades SET funding_cost=?,pnl=gross_pnl-commission_cost-?,accounting_status='VERIFIED',accounting_error=NULL,net_pnl_a=pnl_a-fee_a-?,net_pnl_b=pnl_b-fee_b-? WHERE id=? AND status='CLOSED' AND accounting_status IN ('FUNDING_PENDING','VERIFIED') AND gross_pnl IS NOT NULL",params![funding,funding,fa,fb,id])?;
            if updated!=1{return Err(tokio_rusqlite::Error::Other("Trade not ready for accounting settlement".into()));}
            tx.commit()?;Ok(())
        }).await?;
        Ok(())
    }
    pub async fn request_close(&self, id: i64) -> anyhow::Result<()> {
        self.db.call(move |c| {c.execute("UPDATE trades SET manual_close_requested=1 WHERE id=? AND status NOT IN ('CLOSED','CANCELLED')",[id])?;Ok(())}).await?;
        Ok(())
    }
    pub async fn close_requested(&self, id: i64) -> anyhow::Result<bool> {
        Ok(self
            .db
            .call(move |c| {
                c.query_row(
                    "SELECT manual_close_requested FROM trades WHERE id=?",
                    [id],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(Into::into)
            })
            .await?)
    }
    pub async fn mark_to_market(
        &self,
        id: i64,
        pa: f64,
        pb: f64,
        gross: f64,
        net_percent: f64,
    ) -> anyhow::Result<f64> {
        // Supervision evaluates an owned position every 10 ms, but persisting
        // every valuation fsyncs the WAL each time on the same DB thread the
        // exit path needs. Keep the running peak in memory and persist at a
        // bounded rate; the returned peak stays exact for trailing logic.
        const PERSIST_INTERVAL_MS: i64 = 200;
        let throttle = MARK_TO_MARKET_THROTTLE.get_or_init(DashMap::new);
        let now = super::utils::now_ms();
        let (persist, local_peak) = {
            let mut entry = throttle.entry(id).or_insert((0, 0.0));
            entry.1 = entry.1.max(net_percent);
            (now.saturating_sub(entry.0) >= PERSIST_INTERVAL_MS, entry.1)
        };
        if !persist {
            return Ok(local_peak);
        }
        let peak = self.db.call(move |c| {
            c.execute("UPDATE trades SET last_price_a=?,last_price_b=?,curr_gross_pnl=?,peak_net_percent=MAX(peak_net_percent,?),current_net_estimate=?*entry_price_a*opened_qty_a/100.0,valuation_ms=? WHERE id=?",params![pa,pb,gross,local_peak,net_percent,now,id])?;
            c.query_row("SELECT peak_net_percent FROM trades WHERE id=?",[id],|r|r.get(0)).map_err(Into::into)
        }).await?;
        // The first write after a restart also loads the durable peak.
        // A failed write or read must leave the next tick eligible to retry.
        if let Some(mut entry) = throttle.get_mut(&id) {
            entry.0 = now;
            entry.1 = entry.1.max(peak);
        }
        Ok(peak)
    }
    pub async fn alert(&self, key: String, detail: String) -> anyhow::Result<()> {
        let now = super::utils::now_ms();
        self.db.call(move |c|{c.execute("INSERT INTO reconciliation_alerts(key,observed_ms,detail) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET observed_ms=excluded.observed_ms,detail=excluded.detail",params![key,now,detail])?;Ok(())}).await?;
        Ok(())
    }
    pub async fn project(
        &self,
        t: &ManagedTrade,
        orders: &[JournalOrder],
        closing: bool,
    ) -> anyhow::Result<()> {
        let s = &t.plan.signal;
        let a = aggregate(orders, "A");
        let b = aggregate(orders, "B");
        let unresolved = orders.iter().any(|o| !o.observation.state.terminal());
        if a.closed > a.opened + 1e-8 || b.closed > b.opened + 1e-8 {
            anyhow::bail!("Close quantity exceeds owned exposure");
        }
        let flat = a.remaining() <= 1e-9 && b.remaining() <= 1e-9 && !unresolved;
        let filled = a.opened + b.opened > 0.0;
        let status = if closing && flat {
            if filled {
                "CLOSED"
            } else {
                "CANCELLED"
            }
        } else if closing {
            "CLOSING"
        } else {
            "OPEN"
        };
        let confirmed = orders
            .iter()
            .all(|o| o.observation.fee.is_some() || o.observation.filled_quantity == 0.0);
        let fees = a.fee + b.fee;
        let pa = if s.is_a_higher {
            a.entry_value - a.exit_value
        } else {
            a.exit_value - a.entry_value
        };
        let pb = if s.is_a_higher {
            b.exit_value - b.entry_value
        } else {
            b.entry_value - b.exit_value
        };
        let gross = if flat { Some(pa + pb) } else { None };
        // Funding must be reconciled separately. Never advertise an unaudited net as final.
        let accounting = if !filled {
            "VERIFIED"
        } else if confirmed {
            "FUNDING_PENDING"
        } else {
            "FEES_PENDING"
        };
        let (id, multa, multb) = (t.id, s.mult_a, s.mult_b);
        let (fra, frb) = (t.plan.funding_rate_a, t.plan.funding_rate_b);
        let now = super::utils::now_ms();
        let id_a = orders
            .iter()
            .find(|o| o.leg == "A" && !o.request.reduce_only)
            .and_then(|o| o.observation.order_id.clone());
        let id_b = orders
            .iter()
            .find(|o| o.leg == "B" && !o.request.reduce_only)
            .and_then(|o| o.observation.order_id.clone());
        let spread = if a.entry_price() > 0.0 && b.entry_price() > 0.0 {
            if s.is_a_higher {
                (a.entry_price() / b.entry_price() - 1.0) * 100.0
            } else {
                (b.entry_price() / a.entry_price() - 1.0) * 100.0
            }
        } else {
            0.0
        };
        self.db.call(move |c| {
            let tx=c.transaction()?;
            tx.execute("UPDATE trades SET fee_a=?,fee_b=?,order_id_a=?,order_id_b=?,entry_spread=? WHERE id=?",params![a.fee,b.fee,id_a,id_b,spread,id])?;
            // Never erase an already verified result when this projection sees
            // the same fills: settlement re-projects before settling, and a
            // transient failure between the two must not hide the PnL from the
            // daily-loss and unsettled-entry gates.
            let previous: Option<(String, Option<f64>, Option<f64>, Option<f64>)> = tx
                .query_row(
                    "SELECT COALESCE(accounting_status,''),gross_pnl,commission_cost,pnl FROM trades WHERE id=?",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            let keep_verified = previous.as_ref().is_some_and(|(status, pg, pf, pnl)| {
                status == "VERIFIED"
                    && pnl.is_some()
                    && gross.zip(*pg).is_some_and(|(g, old)| (g - old).abs() < 1e-9)
                    && pf.is_some_and(|old| (fees - old).abs() < 1e-9)
            });
            let (pnl_value, accounting_value) = if keep_verified {
                (
                    previous.as_ref().and_then(|p| p.3),
                    "VERIFIED".to_string(),
                )
            } else {
                (None, accounting.to_string())
            };
            tx.execute("UPDATE trades SET status=?,entry_price_a=?,entry_price_b=?,exit_price_a=?,exit_price_b=?,opened_qty_a=?,opened_qty_b=?,closed_qty_a=?,closed_qty_b=?,contracts_a=?,contracts_b=?,volume=?,commission_cost=?,gross_pnl=?,pnl_a=?,pnl_b=?,pnl=?,accounting_status=?,funding_rate_a=?,funding_rate_b=?,exit_time=CASE WHEN ? THEN COALESCE(exit_time,?) ELSE exit_time END WHERE id=?",params![status,a.entry_price(),b.entry_price(),a.exit_price(),b.exit_price(),a.opened,b.opened,a.closed,b.closed,a.opened/multa,b.opened/multb,a.entry_value.max(b.entry_value),fees,gross,if flat {Some(pa)}else{None},if flat {Some(pb)}else{None},pnl_value,accounting_value,fra,frb,flat,now,id])?;tx.commit()?;Ok(())
        }).await?;
        if status == "CLOSED" || status == "CANCELLED" {
            MARK_TO_MARKET_THROTTLE
                .get_or_init(DashMap::new)
                .remove(&t.id);
        }
        Ok(())
    }
}
#[derive(Default, Clone, Debug)]
pub struct LegTotals {
    pub opened: f64,
    pub closed: f64,
    pub entry_value: f64,
    pub exit_value: f64,
    pub fee: f64,
}
impl LegTotals {
    pub fn remaining(&self) -> f64 {
        (self.opened - self.closed).max(0.0)
    }
    pub fn entry_price(&self) -> f64 {
        if self.opened > 0.0 {
            self.entry_value / self.opened
        } else {
            0.0
        }
    }
    pub fn exit_price(&self) -> Option<f64> {
        if self.closed > 0.0 {
            Some(self.exit_value / self.closed)
        } else {
            None
        }
    }
}
pub fn aggregate(orders: &[JournalOrder], leg: &str) -> LegTotals {
    let mut v = LegTotals::default();
    for o in orders.iter().filter(|o| o.leg == leg) {
        let q = o.observation.filled_quantity;
        let value = q * o.observation.average_price.unwrap_or(0.0);
        if o.request.reduce_only {
            v.closed += q;
            v.exit_value += value;
        } else {
            v.opened += q;
            v.entry_value += value;
        }
        v.fee += o.observation.fee.unwrap_or(0.0);
    }
    v
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::managed::claim;
    use crate::engine::orders::OrderState;
    use crate::state::EngineContext;
    use std::sync::Arc;
    pub(in crate::engine) fn plan() -> Plan {
        Plan {
            entry_fees: None,
            funding_deadline_ms: None,
            funding_settlement_ms: None,
            funding_settlements_ms: None,
            funding_rate_a: None,
            funding_rate_b: None,
            settings: TradingSettings::default(),
            signal: TradeSignal {
                profile_id: "real-default".into(),
                pair: "TESTUSDT".into(),
                exchange_a: "gate".into(),
                exchange_b: "binance".into(),
                direction: "LONG_A_SHORT_B".into(),
                contracts_a: 10.0,
                contracts_b: 10.0,
                target_qty_a: 10.0,
                target_qty_b: 10.0,
                limit_price_a: 1.0,
                limit_price_b: 1.1,
                entry_a: 1.0,
                entry_b: 1.1,
                actual_vol_a_usd: 10.0,
                actual_vol_b_usd: 11.0,
                break_even_pct: 0.2,
                spread: 10.0,
                structural_spread: 0.0,
                close_cross_cost_pct: 0.0,
                is_a_higher: false,
                funding_capture: false,
                expected_funding_pct: 0.0,
                tick_a: 0.01,
                tick_b: 0.01,
                mult_a: 1.0,
                mult_b: 1.0,
            },
        }
    }
    async fn setup() -> Journal {
        let db = Connection::open_in_memory().await.unwrap();
        crate::engine::startup::init_trades_db(&db).await.unwrap();
        let j = Journal { db };
        j.init().await.unwrap();
        j
    }
    fn order(id: i64) -> JournalOrder {
        JournalOrder {
            updated_ms: 0,
            trade_id: id,
            leg: "A".into(),
            exchange: "gate".into(),
            request: OrderRequest {
                client_id: "stable-client-id".into(),
                pair: "TESTUSDT".into(),
                is_buy: true,
                quantity: 10.0,
                limit_price: 1.0,
                reduce_only: false,
                multiplier: 1.0,
                tick_size: 0.01,
                leverage: 1.0,
            },
            observation: OrderObservation {
                order_id: None,
                state: OrderState::Unknown,
                filled_quantity: 0.0,
                average_price: None,
                fee: None,
            },
        }
    }
    fn submission_fill() -> OrderObservation {
        OrderObservation {
            order_id: Some("901".into()),
            state: OrderState::Filled,
            filled_quantity: 10.0,
            average_price: Some(1.0),
            fee: None,
        }
    }

    async fn submission_events(j: &Journal, o: &JournalOrder) -> Vec<(String, String)> {
        let client = o.request.client_id.clone();
        let trade = o.trade_id;
        j.db.call(move |c| {
            let mut stmt = c.prepare(
                "SELECT event, detail FROM execution_events
                 WHERE trade_id=? AND client_id=? ORDER BY id",
            )?;
            let rows = stmt.query_map(params![trade, client], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(rows.collect::<Result<Vec<_>, _>>()?)
        }).await.unwrap()
    }

    async fn assert_single_receipt(j: &Journal, o: &JournalOrder, expected: &OrderObservation) -> i64 {
        let client = o.request.client_id.clone();
        let (count, updated, observed, current, history): (i64, i64, i64, String, String) =
            j.db.call(move |c| {
                c.query_row(
                    "SELECT (SELECT COUNT(*) FROM execution_observations),
                            o.updated_ms, h.observed_ms, o.observation, h.observation
                     FROM execution_orders o JOIN execution_observations h USING(client_id)
                     WHERE o.client_id=?",
                    [client], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                ).map_err(Into::into)
            }).await.unwrap();
        assert_eq!(count, 1);
        assert!(observed > 0);
        assert_eq!(observed, updated);
        for encoded in [current, history] {
            assert_eq!(&serde_json::from_str::<OrderObservation>(&encoded).unwrap(), expected);
        }
        observed
    }

    #[tokio::test]
    async fn submitted_receipt_has_ordered_events_and_no_duplicate_fill_history() {
        let j = setup().await;
        let o = order(j.reserve(plan()).await.unwrap().unwrap());
        j.prepare(&o).await.unwrap();
        let ack = OrderObservation::pending(Some("901".into()));
        j.observe_submission(&o, ack.clone(), 123).await.unwrap();
        let events = submission_events(&j, &o).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, "SUBMIT_RETURNED");
        assert_eq!(events[0].1, "state=Submitted;filled=0;submit_us=123");
        assert_eq!(events[1].0, "RECONCILIATION_DEFERRED");
        assert_eq!(events[1].1, DEFERRED_DETAIL);
        let stamp = assert_single_receipt(&j, &o, &ack).await;
        let clocks = j.db.call(|c| {
            let mut stmt = c.prepare("SELECT at_ms FROM execution_events ORDER BY id")?;
            let rows = stmt.query_map([], |r| r.get::<_, i64>(0))?;
            Ok(rows.collect::<Result<Vec<_>, _>>()?)
        }).await.unwrap();
        assert_eq!(clocks, vec![stamp, stamp]);
        j.observe_submission(&o, ack.clone(), 124).await.unwrap();
        assert_eq!(assert_single_receipt(&j, &o, &ack).await, stamp);
    }

    #[tokio::test]
    async fn terminal_submission_has_one_event_and_regression_writes_nothing() {
        let j = setup().await;
        let o = order(j.reserve(plan()).await.unwrap().unwrap());
        j.prepare(&o).await.unwrap();
        let fill = submission_fill();
        j.observe_submission(&o, fill.clone(), 456).await.unwrap();
        let events = submission_events(&j, &o).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "SUBMIT_RETURNED");
        assert_eq!(events[0].1, "state=Filled;filled=10;submit_us=456");
        let stamp = assert_single_receipt(&j, &o, &fill).await;
        let regression = OrderObservation::pending(fill.order_id.clone());
        assert!(j.observe_submission(&o, regression, 457).await.is_err());
        assert_eq!(submission_events(&j, &o).await, events);
        assert_eq!(assert_single_receipt(&j, &o, &fill).await, stamp);
    }

    #[tokio::test]
    async fn submission_audit_failure_surfaces_without_losing_or_repeating_the_receipt() {
        for action in ["ABORT", "ROLLBACK"] {
            let partial = OrderObservation {
                state: OrderState::PartiallyFilled,
                filled_quantity: 3.0,
                ..submission_fill()
            };
            for (event, receipt) in [
                ("SUBMIT_RETURNED", submission_fill()),
                ("SUBMIT_RETURNED", OrderObservation::rejected()),
                ("RECONCILIATION_DEFERRED", partial),
                ("RECONCILIATION_DEFERRED", OrderObservation::pending(Some("901".into()))),
            ] {
                let j = setup().await;
                let o = order(j.reserve(plan()).await.unwrap().unwrap());
                j.prepare(&o).await.unwrap();
                j.db.call(move |c| {
                    c.execute_batch(&format!(
                        "CREATE TEMP TRIGGER fail_submission BEFORE INSERT ON execution_events
                         WHEN NEW.event='{event}'
                         BEGIN SELECT RAISE({action}, 'submission audit failed'); END;"
                    ))?;
                    Ok(())
                }).await.unwrap();
                let result = j.observe_submission(&o, receipt.clone(), 789).await;
                assert!(result.is_err(), "{action} on {event} was swallowed");
                assert!(j.db.call(|c| Ok(c.is_autocommit())).await.unwrap());
                assert_single_receipt(&j, &o, &receipt).await;
            }
        }
    }

    #[tokio::test]
    async fn restart_preserves_unknown_identity_plan_and_partial_exposure() {
        let path = std::env::temp_dir().join(format!("arb-restart-{}.db", uuid::Uuid::new_v4()));
        let db = Connection::open(&path).await.unwrap();
        crate::engine::startup::init_trades_db(&db).await.unwrap();
        let j = Journal { db };
        j.init().await.unwrap();
        let mut p = plan();
        p.funding_deadline_ms = Some(1_900_000_000_000);
        p.funding_settlement_ms = Some(1_899_999_970_000);
        p.funding_settlements_ms = Some([1_899_999_960_000, 1_899_999_970_000]);
        p.funding_rate_a = Some(0.0012);
        p.funding_rate_b = Some(-0.0001);
        let id = j.reserve(p).await.unwrap().unwrap();
        let o = order(id);
        j.prepare(&o).await.unwrap();
        // Process is lost after sending, before any acknowledgement is recorded.
        j.db.close().await.unwrap();
        let j = Journal {
            db: Connection::open(&path).await.unwrap(),
        };
        j.init().await.unwrap();
        let recovered = j.active().await.unwrap().remove(0);
        let restarted = Arc::new(EngineContext::default());
        let _supervisor = claim(&restarted, recovered.id).unwrap();
        assert!(j.supervisor_orders(&recovered).await.unwrap().is_some());
        assert_eq!(recovered.plan.funding_deadline_ms, Some(1_900_000_000_000));
        assert_eq!(
            recovered.plan.funding_settlement_ms,
            Some(1_899_999_970_000)
        );
        assert_eq!(recovered.plan.funding_rate_a, Some(0.0012));
        assert_eq!(
            recovered.plan.funding_settlements_ms,
            Some([1_899_999_960_000, 1_899_999_970_000])
        );
        assert_eq!(recovered.plan.funding_rate_b, Some(-0.0001));
        assert_eq!(
            j.orders(id).await.unwrap()[0].observation.state,
            OrderState::Unknown
        );
        assert!(j.prepare(&o).await.is_err());
        let fill = OrderObservation {
            order_id: Some("accepted-before-crash".into()),
            state: OrderState::Cancelled,
            filled_quantity: 3.0,
            average_price: Some(1.0),
            fee: None,
        };
        j.observe(&o, fill.clone()).await.unwrap();
        j.observe(&o, fill).await.unwrap();
        j.project(&recovered, &j.orders(id).await.unwrap(), true)
            .await
            .unwrap();
        j.db.close().await.unwrap();
        let j = Journal {
            db: Connection::open(&path).await.unwrap(),
        };
        j.init().await.unwrap();
        assert_eq!(j.active().await.unwrap()[0].state, "CLOSING");
        assert_eq!(
            aggregate(&j.orders(id).await.unwrap(), "A").remaining(),
            3.0
        );
        j.db.close().await.unwrap();
        std::fs::remove_file(path).unwrap();
    }
    #[tokio::test]
    async fn reservation_uses_real_schema_and_blocks_unresolved_entries() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        assert_eq!(j.active().await.unwrap()[0].id, id);
        assert!(j.reserve(plan()).await.unwrap().is_none());
        j.state(id, "CANCELLED", "NO_ORDER").await.unwrap();
        assert!(j.reserve(plan()).await.unwrap().is_some());
    }
    #[tokio::test]
    async fn persistent_money_limits_block_new_reservations() {
        let j = setup().await;
        let mut too_large = plan();
        too_large.settings.max_total_exposure_usdt = 5.0;
        assert!(j.reserve(too_large).await.unwrap().is_none());

        let id = j.reserve(plan()).await.unwrap().unwrap();
        let now = super::super::utils::now_ms();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET status='CLOSED',accounting_status='VERIFIED',pnl=-1.0,exit_time=? WHERE id=?",params![now,id])?;
            Ok(())
        }).await.unwrap();
        let mut after_loss = plan();
        after_loss.settings.daily_loss_limit_usdt = 0.5;
        assert!(j.reserve(after_loss).await.unwrap().is_none());
    }
    #[tokio::test]
    async fn repeated_verified_pair_losses_are_quarantined_for_a_week() {
        let j = setup().await;
        let now = super::super::utils::now_ms();
        let older_loss = now - 2 * 86_400_000;
        let first = j.reserve(plan()).await.unwrap().unwrap();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET status='CLOSED',accounting_status='VERIFIED',pnl=-0.01,exit_time=? WHERE id=?",params![older_loss,first])?;
            Ok(())
        }).await.unwrap();
        assert_eq!(j.recent_verified_pair_losses("TESTUSDT").await.unwrap(), 1);
        assert!(j.pair_loss_quarantines(now).await.unwrap().is_empty());

        let second = j.reserve(plan()).await.unwrap().unwrap();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET status='CLOSED',accounting_status='VERIFIED',pnl=-0.01,exit_time=? WHERE id=?",params![now,second])?;
            Ok(())
        }).await.unwrap();
        assert_eq!(j.recent_verified_pair_losses("TESTUSDT").await.unwrap(), 2);
        assert!(j.reserve(plan()).await.unwrap().is_none());
        let until = older_loss + PAIR_LOSS_QUARANTINE_MS + 1;
        assert_eq!(j.pair_loss_quarantines(until - 1).await.unwrap()["TESTUSDT"], until);
        assert!(j.pair_loss_quarantines(until).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pair_quarantines_follow_the_threshold_loss_and_accounting_corrections() {
        let j = setup().await;
        let now = super::super::utils::now_ms();
        let revision = RISK_STRATEGY_REVISION;
        j.db.call(move |c| {
            c.execute_batch(
                "CREATE TABLE trade_history_archive(trade_id INTEGER PRIMARY KEY, archived_ms INTEGER NOT NULL);
                 CREATE VIEW visible_trades AS SELECT t.* FROM trades t WHERE t.status NOT IN ('CLOSED','CANCELLED')
                    OR NOT EXISTS (SELECT 1 FROM trade_history_archive a WHERE a.trade_id=t.id);",
            )?;
            for (id, pair, age, profile, status, accounting, rev) in [
                (1, "TESTUSDT", 3000, "real-default", "CLOSED", "VERIFIED", revision),
                (2, "TESTUSDT", 2000, "other", "CLOSED", "VERIFIED", revision),
                (3, "TESTUSDT", 1000, "real-default", "CLOSED", "VERIFIED", revision),
                (4, "TESTUSDT", 500, "other", "CLOSED", "VERIFIED", revision - 1),
                (5, "TESTUSDT", 500, "other", "CLOSED", "FUNDING_PENDING", revision),
                (6, "TESTUSDT", 500, "other", "CANCELLED", "VERIFIED", revision),
                (7, "TIE", 4000, "other", "CLOSED", "VERIFIED", revision),
                (8, "TIE", 4000, "other", "CLOSED", "VERIFIED", revision),
            ] {
                c.execute(
                    "INSERT INTO trades(id,pair,exchange_a,exchange_b,direction,volume,entry_price_a,
                     entry_price_b,entry_spread,entry_time,status,profile_id,structural_spread,
                     accounting_status,commission_cost,funding_cost,highest_spread_reached,
                     strategy_revision,pnl,exit_time)
                     VALUES(?,?,'gate','binance','test',10,1,1,1,?,?,?,0,?,0,0,0,?,-0.01,?)",
                    params![id, pair, now - 5000, status, profile, accounting, rev, now - age],
                )?;
            }
            c.execute("INSERT INTO trade_history_archive VALUES (2,?)", [now])?;
            Ok(())
        }).await.unwrap();
        let snapshot = j.pair_loss_quarantines(now).await.unwrap();
        assert_eq!(snapshot.len(), 2);
        assert_eq!(snapshot["TESTUSDT"], now - 2000 + PAIR_LOSS_QUARANTINE_MS + 1);
        assert_eq!(snapshot["TIE"], now - 4000 + PAIR_LOSS_QUARANTINE_MS + 1);
        let orders = new_entry_orders();
        assert_eq!(
            j.reserve_and_prepare_entry(plan(), &orders).await.unwrap(),
            EntryReservation::PairLossQuarantine(3),
        );
        j.db.call(|c| {
            c.execute("UPDATE trades SET pnl=0 WHERE id=3", [])?;
            Ok(())
        }).await.unwrap();
        let revised = j.pair_loss_quarantines(now).await.unwrap();
        assert_eq!(revised["TESTUSDT"], now - 3000 + PAIR_LOSS_QUARANTINE_MS + 1);
        j.db.call(|c| {
            c.execute("UPDATE trades SET pnl=0.01 WHERE id=2", [])?;
            Ok(())
        }).await.unwrap();
        assert!(!j.pair_loss_quarantines(now).await.unwrap().contains_key("TESTUSDT"));
        assert!(matches!(
            j.reserve_and_prepare_entry(plan(), &orders).await.unwrap(),
            EntryReservation::Reserved(_)
        ));
    }
    #[tokio::test]
    async fn losses_from_an_older_risk_revision_do_not_quarantine_corrected_logic() {
        let j = setup().await;
        let now = super::super::utils::now_ms();
        j.db.call(move |c| {
            c.execute(
                "INSERT INTO trades(pair,exchange_a,exchange_b,direction,volume,entry_price_a,entry_price_b,entry_spread,entry_time,status,profile_id,structural_spread,accounting_status,commission_cost,funding_cost,highest_spread_reached,strategy_revision,pnl,exit_time) VALUES('TESTUSDT','gate','binance','test',10,1,1,1,?,'CLOSED','real-default',0,'VERIFIED',0,0,0,1,-0.01,?)",
                params![now - 1_000, now],
            )?;
            Ok(())
        }).await.unwrap();
        assert_eq!(j.recent_verified_pair_losses("TESTUSDT").await.unwrap(), 0);
        assert!(j.reserve(plan()).await.unwrap().is_some());
    }
    #[tokio::test]
    async fn durable_identity_and_cumulative_receipts_cannot_double_count() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let o = order(id);
        j.prepare(&o).await.unwrap();
        assert!(j.prepare(&o).await.is_err());
        let partial = OrderObservation {
            order_id: Some("exchange-id".into()),
            state: OrderState::PartiallyFilled,
            filled_quantity: 3.0,
            average_price: Some(1.0),
            fee: Some(0.01),
        };
        j.observe(&o, partial.clone()).await.unwrap();
        j.observe(&o, partial.clone()).await.unwrap();
        assert_eq!(aggregate(&j.orders(id).await.unwrap(), "A").opened, 3.0);
        let mut cancelled = partial.clone();
        cancelled.state = OrderState::Cancelled;
        j.observe(&o, cancelled).await.unwrap();
        assert!(j.observe(&o, partial).await.is_err());
        let persisted = j.orders(id).await.unwrap();
        assert_eq!(persisted[0].observation.state, OrderState::Cancelled);
        assert_eq!(aggregate(&persisted, "A").fee, 0.01);
    }
    #[tokio::test]
    async fn dual_exit_preparation_is_atomic_and_records_both_intents() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let mut first = order(id);
        first.request.reduce_only = true;
        let mut second = first.clone();
        second.leg = "B".into();
        second.exchange = "kucoin".into();
        second.request.client_id = "stable-client-id-b".into();
        j.prepare_batch_for_send(&[first.clone(), second.clone()], Some("risk-quote".into()))
            .await
            .unwrap();
        let (orders, intents): (i64, i64) = j
            .db
            .call(move |connection| {
                Ok((
                    connection.query_row(
                        "SELECT COUNT(*) FROM execution_orders WHERE trade_id=?",
                        [id],
                        |row| row.get(0),
                    )?,
                    connection.query_row(
                        "SELECT COUNT(*) FROM execution_events WHERE trade_id=? AND event='SEND_STARTED' AND detail='risk-quote'",
                        [id],
                        |row| row.get(0),
                    )?,
                ))
            })
            .await
            .unwrap();
        assert_eq!((orders, intents), (2, 2));

        let mut third = first.clone();
        third.request.client_id = "must-roll-back".into();
        assert!(j
            .prepare_batch_for_send(&[third, first], None)
            .await
            .is_err());
        let rolled_back: i64 = j
            .db
            .call(|connection| {
                connection
                    .query_row(
                        "SELECT (SELECT COUNT(*) FROM execution_orders WHERE client_id='must-roll-back')
                              + (SELECT COUNT(*) FROM execution_events WHERE client_id='must-roll-back')",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(Into::into)
            })
            .await
            .unwrap();
        assert_eq!(rolled_back, 0);
    }
    #[tokio::test]
    async fn entry_reservation_and_both_send_intents_commit_together() {
        let j = setup().await;
        let first = order(0);
        let mut second = first.clone();
        second.leg = "B".into(); second.exchange = "binance".into();
        second.request.client_id = "atomic-client-id-b".into();
        let id = match j.reserve_and_prepare_entry(plan(), &[first, second]).await.unwrap() {
            EntryReservation::Reserved(id) => id,
            result => panic!("unexpected reservation result: {result:?}"),
        };
        assert_eq!(j.orders(id).await.unwrap().len(), 2);
        let intents: i64 = j.db.call(move |c| {
            c.query_row("SELECT COUNT(*) FROM execution_events WHERE trade_id=? AND event='SEND_STARTED'",[id],|r|r.get(0)).map_err(Into::into)
        }).await.unwrap();
        assert_eq!(intents, 2);
    }
    #[tokio::test]
    async fn entry_reservation_rolls_back_trade_when_an_order_identity_conflicts() {
        let j = setup().await;
        let occupied_id = j.reserve(plan()).await.unwrap().unwrap();
        j.prepare(&order(occupied_id)).await.unwrap();
        j.state(occupied_id, "CANCELLED", "test setup").await.unwrap();
        let first = order(0);
        let mut second = first.clone();
        second.leg = "B".into(); second.exchange = "binance".into();
        second.request.client_id = "rollback-client-id-b".into();
        assert!(j.reserve_and_prepare_entry(plan(), &[first, second]).await.is_err());
        assert!(j.active().await.unwrap().is_empty());
        let count: i64 = j.db.call(|c| c.query_row("SELECT COUNT(*) FROM trades",[],|r|r.get(0)).map_err(Into::into)).await.unwrap();
        assert_eq!(count, 1);
    }
    #[tokio::test]
    async fn partial_close_cannot_be_reported_flat() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let mut o = order(id);
        o.observation = OrderObservation {
            order_id: Some("entry".into()),
            state: OrderState::Filled,
            filled_quantity: 10.0,
            average_price: Some(1.0),
            fee: Some(0.01),
        };
        let mut close = o.clone();
        close.request.reduce_only = true;
        close.request.client_id = "close".into();
        close.observation.state = OrderState::Cancelled;
        close.observation.filled_quantity = 4.0;
        let t = j.active().await.unwrap().remove(0);
        j.project(&t, &[o, close], true).await.unwrap();
        assert_eq!(j.active().await.unwrap()[0].state, "CLOSING");
        let net: Option<f64> =
            j.db.call(move |c| {
                c.query_row("SELECT pnl FROM trades WHERE id=?", [id], |r| r.get(0))
                    .map_err(Into::into)
            })
            .await
            .unwrap();
        assert!(net.is_none());
    }
    #[tokio::test]
    async fn funding_bounds_track_a_late_fill_but_ignore_a_later_fee_only_update() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let order = order(id);
        j.prepare(&order).await.unwrap();
        let mut fill = OrderObservation {
            order_id: Some("fill".into()),
            state: OrderState::Cancelled,
            filled_quantity: 4.0,
            average_price: Some(1.0),
            fee: None,
        };
        j.observe(&order, fill.clone()).await.unwrap();
        fill.filled_quantity = 10.0;
        fill.state = OrderState::Filled;
        j.observe(&order, fill.clone()).await.unwrap();
        fill.fee = Some(0.01);
        j.observe(&order, fill).await.unwrap();
        let start = super::super::utils::now_ms();
        j.db.call(move |c| {
            c.execute(
                "UPDATE execution_observations SET observed_ms=? + CASE
                       WHEN json_extract(observation,'$.filled_quantity')=4 THEN 5
                       WHEN json_extract(observation,'$.fee') IS NULL THEN 20
                       ELSE 100 END",
                [start],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let (bounds, next) = j.funding_bounds(id, start + 10).await.unwrap();
        let span = bounds[&order.request.client_id];
        assert!(span.submitted_ms <= start);
        assert_eq!(span.confirmed_ms, start + 20);
        assert_eq!(next, None);
    }

    fn new_entry_orders() -> [JournalOrder; 2] {
        let a = order(0);
        let mut b = a.clone();
        b.leg = "B".into();
        b.exchange = "binance".into();
        b.request.client_id = "other-id".into();
        [a, b]
    }

    #[tokio::test]
    async fn reversed_entry_records_one_check_on_a_and_preserves_the_signal() {
        let j = setup().await;
        let [a, b] = new_entry_orders();
        let candidate = plan();
        let original = serde_json::to_string(&candidate).unwrap();
        let checked_ms = 1_797_645_505_653_i64;
        let detail = r#"{"vwap_a":0.99,"vwap_b":1.1,"worst_pct":-0.28}"#;
        let result = j.reserve_and_claim_entry(
            candidate,
            &[b.clone(), a.clone()],
            move |_, _| Ok((checked_ms, detail.to_owned(), 11.0)),
            Some,
        ).await.unwrap();
        let EntryReservation::Reserved(id) = result else { panic!("entry reservation failed") };
        let (saved, events) = j.db.call(move |c| {
            let saved: String = c.query_row(
                "SELECT plan FROM execution_plans WHERE trade_id=?", [id], |r| r.get(0),
            )?;
            let mut stmt = c.prepare(
                "SELECT client_id,event,at_ms,detail FROM execution_events WHERE trade_id=? ORDER BY id",
            )?;
            let rows = stmt.query_map([id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?, r.get::<_, Option<String>>(3)?))
            })?;
            Ok((saved, rows.collect::<rusqlite::Result<Vec<_>>>()?))
        }).await.unwrap();
        assert_eq!(saved, original);
        assert_eq!(events.len(), 3);
        for order in [&a, &b] {
            assert!(events.iter().any(|(client, event, _, detail)| {
                client == &order.request.client_id && event == "SEND_STARTED" && detail.is_none()
            }));
        }
        let (client, event, at_ms, payload) = &events[2];
        assert_eq!(client, &a.request.client_id);
        assert_eq!(event, "ENTRY_CHECKED");
        assert_eq!(*at_ms, checked_ms);
        assert_eq!(payload.as_deref(), Some(detail));
        let check: serde_json::Value = serde_json::from_str(payload.as_ref().unwrap()).unwrap();
        assert_eq!(check["worst_pct"], -0.28);
    }

    #[tokio::test]
    async fn mismatched_ledger_identity_disables_only_the_saved_fee_estimate() {
        let j = setup().await;
        let mut candidate = plan();
        let s = &candidate.signal;
        candidate.entry_fees = Some([&s.exchange_a, &s.exchange_b].map(|venue| EntryFee {
            venue: venue.clone(),
            pair: s.pair.clone(),
            profile_id: s.profile_id.clone(),
            rate: 0.0005,
            requested_ms: crate::engine::utils::now_ms(),
        }));
        let id = j.reserve(candidate).await.unwrap().unwrap();
        assert!(j.active().await.unwrap()[0].plan.entry_fees.is_some());
        j.db.call(move |c| {
            c.execute("UPDATE trades SET profile_id='other' WHERE id=?", [id])?;
            Ok(())
        }).await.unwrap();
        let rows = j.active().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, id);
        assert!(rows[0].plan.entry_fees.is_none());
    }

    #[tokio::test]
    async fn final_vwap_rechecks_aggregate_exposure_before_claiming_orders() {
        let j = setup().await;
        // An existing trade has already reserved $11 on this profile.
        let mut existing = plan();
        existing.signal.pair = "OTHERUSDT".into();
        let open_id = j.reserve(existing).await.unwrap().unwrap();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET status='OPEN' WHERE id=?", [open_id])?;
            Ok(())
        }).await.unwrap();

        let mut candidate = plan();
        candidate.settings.max_active_trades = 2;
        candidate.settings.max_total_exposure_usdt = 17.0;
        candidate.settings.trade_volume = 6.0;
        let s = &mut candidate.signal;
        s.target_qty_a = 60.0;
        s.target_qty_b = 60.0;
        s.contracts_a = 60.0;
        s.contracts_b = 60.0;
        s.tick_a = 0.00001;
        s.tick_b = 0.00001;
        s.entry_a = 0.09850;
        s.entry_b = 0.10000;
        s.spread = (s.entry_b - s.entry_a) / s.entry_a * 100.0;
        s.limit_price_a = 0.09854;
        s.limit_price_b = 0.09995;
        s.actual_vol_a_usd = s.target_qty_a * s.limit_price_a;
        s.actual_vol_b_usd = s.target_qty_b * s.entry_b;
        let mut orders = new_entry_orders();
        for (order, limit) in orders.iter_mut().zip([s.limit_price_a, s.limit_price_b]) {
            order.request.quantity = 60.0;
            order.request.tick_size = 0.00001;
            order.request.limit_price = limit;
        }
        orders[1].request.is_buy = false;
        // The short improved one tick while the long rose too. Both
        // prices still meet the profile, but $11 + $6.0006 exceeds $17.
        let improved = |s: &TradeSignal, _: &TradingSettings| {
            Ok((10_100, "{}".to_owned(), s.target_qty_b * 0.10001))
        };
        let result = j.reserve_and_claim_entry(
            candidate.clone(), &orders, improved,
            |_| -> Option<i64> { panic!("failed exposure check must precede claim") },
        ).await.unwrap();
        assert_eq!(result, EntryReservation::MarketChanged("rejected_commit_exposure"));
        let counts: [i64; 4] = j.db.call(|c| {
            c.query_row(
                "SELECT (SELECT COUNT(*) FROM trades), (SELECT COUNT(*) FROM execution_plans),
                        (SELECT COUNT(*) FROM execution_orders), (SELECT COUNT(*) FROM execution_events)",
                [], |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?]),
            ).map_err(Into::into)
        }).await.unwrap();
        assert_eq!(counts, [1, 1, 0, 0]);

        // Retrying the same identities exactly at the cap must persist
        // the raised volume and must not count the staged trade twice.
        candidate.settings.max_total_exposure_usdt = 17.0006;
        let EntryReservation::Reserved(id) = j.reserve_and_claim_entry(
            candidate, &orders, improved, Some,
        ).await.unwrap() else { panic!("expected reservation at the cap") };
        let volume: f64 = j.db.call(move |c| {
            c.query_row("SELECT volume FROM trades WHERE id=?", [id], |r| r.get(0))
                .map_err(Into::into)
        }).await.unwrap();
        assert!((volume - 6.0006).abs() < 1e-12);
    }

    #[tokio::test]
    async fn final_exposure_never_shrinks_the_reservation_even_without_a_cap() {
        let j = setup().await;
        let mut candidate = plan();
        candidate.settings.max_total_exposure_usdt = 0.0;
        let EntryReservation::Reserved(id) = j.reserve_and_claim_entry(
            candidate, &new_entry_orders(), |_, _| Ok((10_100, "{}".into(), 10.99)), Some,
        ).await.unwrap() else { panic!("unexpected exposure rejection") };
        let volume: f64 = j.db.call(move |c| {
            c.query_row("SELECT volume FROM trades WHERE id=?", [id], |r| r.get(0))
                .map_err(Into::into)
        }).await.unwrap();
        assert_eq!(volume, 11.0);
    }

    #[tokio::test]
    async fn failed_entry_check_write_rolls_back_the_pair_and_releases_ownership() {
        let j = setup().await;
        j.db.call(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER fail_entry_check BEFORE INSERT ON execution_events
                 WHEN NEW.event='ENTRY_CHECKED'
                 BEGIN SELECT RAISE(ABORT, 'entry check failed'); END;",
            )?;
            Ok(())
        }).await.unwrap();
        let ctx = Arc::new(EngineContext::default());
        let owner_ctx = Arc::clone(&ctx);
        let result = j.reserve_and_claim_entry(
            plan(), &new_entry_orders(), Journal::test_entry_check, move |id| claim(&owner_ctx, id),
        ).await;
        assert!(result.is_err());
        let count: i64 = j.db.call(|c| {
            c.query_row(
                "SELECT (SELECT COUNT(*) FROM trades) + (SELECT COUNT(*) FROM execution_plans)
                        + (SELECT COUNT(*) FROM execution_orders) + (SELECT COUNT(*) FROM execution_events)",
                [], |r| r.get(0),
            ).map_err(Into::into)
        }).await.unwrap();
        assert_eq!(count, 0);
        assert!(claim(&ctx, 1).is_some());
    }

    #[tokio::test]
    async fn market_change_rolls_back_both_legs_without_claim_and_allows_retry() {
        use std::sync::atomic::{AtomicBool, Ordering};

        async fn counts(j: &Journal) -> [i64; 5] {
            j.db.call(|c| {
                c.query_row(
                    "SELECT total_changes(),
                            (SELECT COUNT(*) FROM trades),
                            (SELECT COUNT(*) FROM execution_plans),
                            (SELECT COUNT(*) FROM execution_orders),
                            (SELECT COUNT(*) FROM execution_events)",
                    [],
                    |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?]),
                ).map_err(Into::into)
            }).await.unwrap()
        }

        let j = setup().await;
        let before = counts(&j).await[0];
        let orders = new_entry_orders();
        let mut candidate = plan();
        candidate.settings.max_total_exposure_usdt = 12.0;
        let claimed = Arc::new(AtomicBool::new(false));
        let claim_called = Arc::clone(&claimed);
        let result = j.reserve_and_claim_entry(
            candidate.clone(),
            &orders,
            |signal, settings| {
                if signal.exchange_a != "gate" || signal.exchange_b != "binance"
                    || settings.max_total_exposure_usdt != 12.0
                {
                    return Err("wrong_plan");
                }
                Err("stale_leg_b")
            },
            move |id| {
                claim_called.store(true, Ordering::SeqCst);
                Some(id)
            },
        ).await.unwrap();
        assert_eq!(result, EntryReservation::MarketChanged("stale_leg_b"));
        assert!(!claimed.load(Ordering::SeqCst));
        // SQLite counts even rolled-back writes in total_changes(). Verify
        // all six inserts ran before validation and none survived the veto.
        assert_eq!(counts(&j).await, [before + 6, 0, 0, 0, 0]);

        // The rejected attempt must not consume the pair slot or either client ID.
        let EntryReservation::Reserved(id) =
            j.reserve_and_prepare_entry(candidate, &orders).await.unwrap()
        else {
            panic!("valid retry rejected");
        };
        assert_eq!(counts(&j).await, [before + 13, 1, 1, 2, 3]);
        assert_eq!(j.orders(id).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn supervisor_cannot_steal_entry_before_dispatcher_resumes() {
        let j = setup().await;
        let ctx = Arc::new(EngineContext::default());
        let owner_ctx = Arc::clone(&ctx);
        let orders = new_entry_orders();
        let (resume, wait) = std::sync::mpsc::channel();
        let mut reservation = Box::pin(j.reserve_and_claim_entry(plan(), &orders, Journal::test_entry_check, move |id| {
            // Hold the worker until the dispatch future has yielded. Queue
            // active() behind the commit, without polling the dispatch reply.
            let _ = wait.recv();
            claim(&owner_ctx, id)
        }));
        assert!(futures_util::poll!(reservation.as_mut()).is_pending());
        resume.send(()).unwrap();
        let row = j.active().await.unwrap().remove(0);
        assert_eq!(row.state, "ENTRY");
        assert!(claim(&ctx, row.id).is_none());
        assert!(claim(&ctx, row.id + 1).is_some(), "unrelated trade remains available");

        // A cancelled dispatcher drops its unconsumed SQLite reply. The
        // supervisor must recover this entry as unknown, without resending.
        drop(reservation);
        let _supervisor = claim(&ctx, row.id).unwrap();
        let pending = j.supervisor_orders(&row).await.unwrap().unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|o| o.observation.state == OrderState::Unknown));
    }

    #[tokio::test]
    async fn stale_entry_snapshot_cannot_interrupt_a_successful_open() {
        let j = setup().await;
        let ctx = Arc::new(EngineContext::default());
        let owner_ctx = Arc::clone(&ctx);
        let EntryReservation::Reserved(owner) = j.reserve_and_claim_entry(
            plan(), &new_entry_orders(), Journal::test_entry_check, move |id| claim(&owner_ctx, id)
        ).await.unwrap() else { panic!("entry reservation failed") };
        let stale = j.active().await.unwrap().remove(0);
        assert_eq!(stale.state, "ENTRY");
        assert!(claim(&ctx, stale.id).is_none());
        j.state(stale.id, "OPEN", "test").await.unwrap();
        drop(owner);
        let _supervisor = claim(&ctx, stale.id).unwrap();
        assert!(j.supervisor_orders(&stale).await.unwrap().is_none());
        assert_eq!(j.active().await.unwrap()[0].state, "OPEN");
    }

    #[tokio::test]
    async fn supervisor_skips_stale_state_and_reason_but_keeps_current_residuals() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let entry = j.active().await.unwrap().remove(0);
        let empty = j.supervisor_orders(&entry).await.unwrap().unwrap();
        assert!(empty.is_empty());
        j.state(id, "OPEN", "").await.unwrap();
        let open = j.active().await.unwrap().remove(0);
        let mut a = order(id);
        a.request.reduce_only = true;
        let mut b = a.clone();
        b.leg = "B".into();
        b.request.client_id = "other-id".into();
        j.state(id, "CLOSING", "TP").await.unwrap();
        j.prepare_batch_for_send(&[b.clone(), a], None)
            .await
            .unwrap();
        j.observe(&b, submission_fill()).await.unwrap();
        assert!(j.supervisor_orders(&open).await.unwrap().is_none());
        let closing = j.active().await.unwrap().remove(0);
        let orders = j.supervisor_orders(&closing).await.unwrap().unwrap();
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].leg, "B");
        assert_eq!(orders[0].observation, submission_fill());
        assert_eq!(orders[1].leg, "A");
        assert_eq!(orders[1].observation.state, OrderState::Unknown);

        j.state(id, "CLOSING", "MANUAL_CLOSE").await.unwrap();
        assert!(j.supervisor_orders(&closing).await.unwrap().is_none());
        let manual = j.active().await.unwrap().remove(0);
        j.state(id, "RECONCILING", "MANUAL_CLOSE").await.unwrap();
        assert!(j.supervisor_orders(&manual).await.unwrap().is_none());
        let current = j.active().await.unwrap().remove(0);
        let orders = j.supervisor_orders(&current).await.unwrap().unwrap();
        assert_eq!(orders.len(), 2);
    }

    #[tokio::test]
    async fn cancelled_trade_is_never_an_empty_active_trade() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        j.state(id, "CLOSING", "ENTRY_UNFILLED").await.unwrap();
        let mut stale = j.active().await.unwrap().remove(0);
        let empty = j.supervisor_orders(&stale).await.unwrap().unwrap();
        assert!(empty.is_empty());
        j.state(id, "CANCELLED", "ENTRY_UNFILLED").await.unwrap();
        assert!(j.supervisor_orders(&stale).await.unwrap().is_none());
        stale.state = "CANCELLED".into();
        assert!(j.supervisor_orders(&stale).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn conflicting_owner_rolls_back_both_send_intents() {
        let j = setup().await;
        let ctx = Arc::new(EngineContext::default());
        let _existing = claim(&ctx, 1).unwrap();
        let owner_ctx = Arc::clone(&ctx);
        let result = j.reserve_and_claim_entry(
            plan(), &new_entry_orders(), Journal::test_entry_check, move |id| claim(&owner_ctx, id)
        ).await;
        assert!(result.is_err());
        assert!(j.active().await.unwrap().is_empty());
        assert!(j.orders(1).await.unwrap().is_empty());
        assert!(claim(&ctx, 1).is_none(), "rollback must preserve the existing owner");
        let count: i64 = j.db.call(|c| {
            c.query_row("SELECT COUNT(*) FROM execution_events", [], |r| r.get(0))
                .map_err(Into::into)
        }).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn dispatcher_panic_releases_entry_for_recovery() {
        let j = setup().await;
        let ctx = Arc::new(EngineContext::default());
        let owner_ctx = Arc::clone(&ctx);
        let EntryReservation::Reserved(owner) = j.reserve_and_claim_entry(
            plan(), &new_entry_orders(), Journal::test_entry_check, move |id| claim(&owner_ctx, id)
        ).await.unwrap() else { panic!("entry reservation failed") };
        let task = tokio::spawn(async move {
            let _owner = owner;
            panic!("simulated dispatcher failure");
        });
        assert!(task.await.unwrap_err().is_panic());
        let pending = j.active().await.unwrap().remove(0);
        assert!(claim(&ctx, pending.id).is_some());
        assert!(j.supervisor_orders(&pending).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn closing_residual_blocks_new_entries_on_an_unrelated_pair_and_profile() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET pair='OTHER',profile_id='another',status='CLOSING' WHERE id=?", [id])?;
            Ok(())
        }).await.unwrap();
        assert_eq!(
            j.reserve_and_prepare_entry(plan(), &new_entry_orders()).await.unwrap(),
            EntryReservation::Rejected,
        );
        assert!(j.reserve(plan()).await.unwrap().is_none());
        j.state(id, "CANCELLED", "ENTRY_UNFILLED").await.unwrap();
        assert!(matches!(
            j.reserve_and_prepare_entry(plan(), &new_entry_orders()).await.unwrap(),
            EntryReservation::Reserved(_),
        ));
    }

    #[tokio::test]
    async fn reservation_covers_the_larger_leg_at_the_checked_prices() {
        let j = setup().await;
        let mut candidate = plan();
        candidate.settings.max_total_exposure_usdt = 10.5;
        let orders = new_entry_orders();
        assert_eq!(
            j.reserve_and_prepare_entry(candidate, &orders).await.unwrap(),
            EntryReservation::Rejected,
        );
        let EntryReservation::Reserved(id) =
            j.reserve_and_prepare_entry(plan(), &orders).await.unwrap()
        else {
            panic!("valid reservation rejected");
        };
        let volume: f64 = j.db.call(move |c| {
            c.query_row("SELECT volume FROM trades WHERE id=?", [id], |r| r.get(0))
                .map_err(Into::into)
        }).await.unwrap();
        assert_eq!(volume, 11.0);
    }

    #[tokio::test]
    async fn only_recent_unverified_closes_block_reservation_and_health() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let end = super::super::utils::now_ms();
        j.db.call(move |c| {
            c.execute("UPDATE trades SET status='CLOSED',accounting_status='FUNDING_PENDING',exit_time=? WHERE id=?",params![end,id])?;
            Ok(())
        }).await.unwrap();
        let orders = new_entry_orders();
        assert_eq!(
            j.reserve_and_prepare_entry(plan(), &orders).await.unwrap(),
            EntryReservation::UnsettledAccounting(1)
        );
        assert_eq!(
            j.accounting_blocks().await.unwrap(),
            vec![serde_json::json!({
                "profile_id": "real-default",
                "trade_id": id,
                "accounting_status": "FUNDING_PENDING",
                "blocked_until_ms": end + ACCOUNTING_BLOCK_MS
            })]
        );
        j.db.call(move |c| {
            c.execute(
                "UPDATE trades SET exit_time=? WHERE id=?",
                params![end - ACCOUNTING_BLOCK_MS, id],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        assert!(j.accounting_blocks().await.unwrap().is_empty());
        assert_eq!(j.accounting_due().await.unwrap().len(), 1);
        assert!(matches!(
            j.reserve_and_prepare_entry(plan(), &orders).await.unwrap(),
            EntryReservation::Reserved(_)
        ));
    }

    #[tokio::test]
    async fn valuation_keeps_current_loss_separate_from_trailing_peak() {
        let j = setup().await;
        let id = 42_049i64; // The process-wide peak cache is shared across test databases.
        j.db.call(move |c| {
            c.execute(
                "INSERT INTO trades(id,pair,exchange_a,exchange_b,direction,volume,entry_price_a,entry_price_b,
                     entry_spread,entry_time,highest_spread_reached,status,opened_qty_a,peak_net_percent)
                 VALUES(?,'OTHERUSDT','gate','binance','gate>binance',100,10,9,1,1,1,'OPEN',10,0.12)",
                [id],
            )?;
            Ok(())
        }).await.unwrap();
        let peak = j.mark_to_market(id, 10.02, 9.0, -0.2, -0.4).await.unwrap();
        assert_eq!(peak, 0.12);
        let net: f64 =
            j.db.call(move |c| {
                c.query_row(
                    "SELECT current_net_estimate FROM trades WHERE id=?",
                    [id],
                    |r| r.get(0),
                )
                .map_err(Into::into)
            })
            .await
            .unwrap();
        assert!((net + 0.4).abs() < 1e-10);
        let mut next = plan();
        next.settings.daily_loss_limit_usdt = 0.3;
        assert!(matches!(
            j.reserve_and_prepare_entry(next, &new_entry_orders()).await.unwrap(),
            EntryReservation::DailyLossLimit(loss) if (loss + 0.4).abs() < 1e-10
        ));
    }

    #[tokio::test]
    async fn valuation_failure_does_not_hide_the_persisted_peak_until_the_next_interval() {
        let j = setup().await;
        let id = 42_050i64;
        j.db.call(move |c| {
            c.execute(
                "INSERT INTO trades(id,pair,exchange_a,exchange_b,direction,volume,entry_price_a,entry_price_b,
                     entry_spread,entry_time,highest_spread_reached,status,opened_qty_a,peak_net_percent)
                 VALUES(?,'PEAKUSDT','gate','binance','gate>binance',100,10,9,1,1,1,'OPEN',10,0.60)",
                [id],
            )?;
            c.execute_batch(
                "CREATE TEMP TRIGGER fail_mark BEFORE UPDATE OF valuation_ms ON trades
                 BEGIN SELECT RAISE(ABORT, 'valuation unavailable'); END;",
            )?;
            Ok(())
        }).await.unwrap();
        assert!(j.mark_to_market(id, 10.0, 9.0, -0.01, -0.01).await.is_err());
        let cache = MARK_TO_MARKET_THROTTLE.get().unwrap();
        assert_eq!(cache.get(&id).unwrap().0, 0);
        j.db.call(|c| {
            c.execute_batch("DROP TRIGGER fail_mark")?;
            Ok(())
        }).await.unwrap();
        assert_eq!(j.mark_to_market(id, 10.0, 9.0, -0.02, -0.02).await.unwrap(), 0.60);
        assert!(cache.get(&id).unwrap().0 > 0);
        assert_eq!(cache.remove(&id).unwrap().1.1, 0.60);
    }

    #[tokio::test]
    async fn manual_close_request_survives_projection() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        j.request_close(id).await.unwrap();
        j.state(id, "OPEN", "").await.unwrap();
        assert!(j.close_requested(id).await.unwrap());
        assert_eq!(j.mark_to_market(id, 1.0, 1.0, 0.3, 3.0).await.unwrap(), 3.0);
        assert_eq!(j.mark_to_market(id, 1.0, 1.0, 0.1, 1.0).await.unwrap(), 3.0);
    }
    #[tokio::test]
    async fn funding_reconciliation_is_idempotent_and_cannot_double_assign_events() {
        let j = setup().await;
        let id = j.reserve(plan()).await.unwrap().unwrap();
        let t = j.active().await.unwrap().remove(0);
        let mut entry = order(id);
        entry.observation = OrderObservation {
            order_id: Some("entry".into()),
            state: OrderState::Filled,
            filled_quantity: 10.0,
            average_price: Some(1.0),
            fee: Some(0.01),
        };
        let mut close = entry.clone();
        close.request.reduce_only = true;
        close.request.client_id = "exit".into();
        close.observation.order_id = Some("exit".into());
        let orders = vec![entry, close];
        let event = (
            "gate".to_string(),
            super::super::orders::FundingEvent {
                id: "funding-1".into(),
                time_ms: t.created_ms + 1,
                cost: 0.005,
            },
        );
        for _ in 0..2 {
            j.project(&t, &orders, true).await.unwrap();
            j.settle(id, vec![event.clone(), event.clone()])
                .await
                .unwrap();
        }
        // A later ledger failure (before settle) must preserve verified PnL.
        j.project(&t, &orders, true).await.unwrap();
        j.accounting_attempt(id, Some("ledger unavailable".into()))
            .await
            .unwrap();
        assert!(j.accounting_blocks().await.unwrap().is_empty());
        let (net, count): (f64, i64) =
            j.db.call(move |c| {
                Ok((
                    c.query_row("SELECT pnl FROM trades WHERE id=?", [id], |r| r.get(0))?,
                    c.query_row("SELECT COUNT(*) FROM funding_events", [], |r| r.get(0))?,
                ))
            })
            .await
            .unwrap();
        assert!((net + 0.025).abs() < 1e-10);
        assert_eq!(count, 1);
        let second = j.reserve(plan()).await.unwrap().unwrap();
        assert!(j.settle(second, vec![event]).await.is_err());
    }
}
