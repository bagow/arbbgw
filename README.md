# CEX Arbitrage

Cross-exchange arbitrage for linear USDT perpetual futures. This is execution software, not a profit guarantee: a positive displayed spread can become a loss after fills, fees, funding, slippage, and exit.

## Components

| Path | Purpose |
| --- | --- |
| `core-node/` | Rust trading engine: market data, EMA/funding scanner, execution, position management, and reconciliation. |
| `vps-api/` | Rust/Axum API for profiles, history, health, and manual-close requests. |
| `shared/` | Shared models and settings. |
| `public/` | Static dashboard (plain HTML/CSS/JavaScript). |
| `src/index.js` | Cloudflare Worker: static site and `/api/*` proxy. |

Trading credentials and execution stay on the VPS. Cloudflare and the browser never receive exchange keys.

## Trading model

- Live managed execution is supported only for adapters with verified order-state reconciliation (currently Binance, KuCoin, and Gate; a market-data collector alone is not execution support).
- Entries use price-bounded IOC orders. New unmanaged maker orders and unrestricted market entries are not used.
- A trade plan and unique client-order IDs are durably stored before orders are sent.
- An acknowledgement is not a fill. Quantities, average prices, fees, and partial fills are reconciled from the exchange.
- Unknown order outcomes are never retried as new orders. The original ID is checked until resolved; unresolved exposure pauses new entries.
- Existing positions are supervised independently of new signals, market ticks, or an enabled profile. Emergency reduction may use reduce-only market orders and can realize a loss.

Each route keeps the best executable price direction and, when different, the direction that receives funding. Matching directions share the same quote. Both use a common lot inside the notional tolerance of both venues. The scanner uses VWAP for costs and the last consumed exit levels for the hard stop. Before reserving an order the engine checks the tick-rounded IOC limits against the same budgets, exchange filters and hard stop.

The default strategy uses an executable L2 spread, a verified EMA structural baseline, round-trip fees, depth, margin, lot-size, freshness, and risk checks. The optional funding-capture path enters only near synchronized funding settlements when conservative funding credit covers immediate liquidation costs and the retained profit target. The scanner estimates each payment using its own venue's entry price. It caps the credit at the rate differential on the smaller notional and retains the 20% haircut. The larger notional is the denominator for both net unwind and minimum profit at VWAP and at each pair of IOC limits. Actual funding requires unique exchange ledger records.

### Candidate selection and execution

Startup fetches closed candle history for at most two venue instruments at a time. Both sides of a symbol are scheduled together. The first pass prioritizes symbols available to an active EMA profile on both venues. The log counts symbols with fresh qualifying turnover and a feasible common lot at a nonnegative quoted spread within the profile ceiling in `LotReady`. The remaining symbols with qualifying turnover appear in `Liquid`. All others, including blacklisted symbols, stay in the queue as `Other`. Within each group, routes with recent nonpositive premiums in both directions come last. Ties use descending valid quoted spread and then symbol. Background retries apply the same order to routes missing history. If the first scan finds no shared symbols, the engine checks local state every second until both feeds have one in common. These priorities affect download order only. Binance and KuCoin use the same closed 15-minute candle window for each symbol. The first available download slot fixes both boundaries for that symbol, including retries. A background round chooses a new window when it acquires its permit. Each complete pair goes through history validation immediately. The first verified history is logged separately from completion of the full pass. Gaps and short windows still block the affected routes.

The startup log separates matched venue histories from verified routes. `Coverage rejections` counts the first failed check for each unverified combination. Duplicate closes must agree on price. Each history uses the current EMA time constant when both venues have responded. When candles arrive after live quotes, the historical EMA includes the last matched close. Only later live ticks contribute to the updated mean. Until history is verified, the engine keeps the weights and contributions for the last three 15-minute boundaries so a delayed match retains the correct weight of each subsequent tick. An unmatched overlap counts as a live gap. A shorter retry cannot truncate an independently verified, uninterrupted live window. Direction changes observed in either source still block the affected side. Each background pass shares one bounded wait for fresh books and keeps the same two-request limit.

Discovery retains the full precision of the quoted spread, EMA reserve and volatility through the scanner's budget checks. For directional persistence only, a price ratio within four machine epsilons of one counts as equal. This resets both directional clocks when bids and asks have equal decimal midpoints but their floating-point sums differ slightly. Execution prices still use the venue tick grids.

The structural reserve includes the two half-widths at discovery, each relative to its venue midpoint. The scanner prices the same widths on the two depth snapshots used for the opening VWAP. Only an increase in their sum raises the reserve. The signal carries both the resulting reserve and its included crossing cost in `close_cross_cost_pct`. Preflight and the final transaction check each compare their own books with that signal using the same rule for VWAP and tick-rounded IOC limits. The final check records `structural_reserve_pct`. Changes in quantity deeper in the book are assessed separately by the full-size liquidation and stop checks. Funding capture continues to price the unwind directly.

For Binance and KuCoin the two L1 snapshots share a point in time. The scanner holds the first venue until it can read the second. If the second venue is busy, the scanner releases the first and retries in reverse lock order. After a second conflict, discovery releases both guards and makes one final nonblocking attempt to read both venues together. If either venue is still busy or missing, the scanner skips the snapshot. The exit fallback keeps its original two attempts. The counters `l1_snapshot_retries_total`, `l1_snapshot_final_tries_total` and `l1_snapshot_skips_total` count snapshots that needed a retry, reached the final attempt and failed, respectively. The entry and reservation checks also compare the latest cached 24-hour turnover on each venue with the profile minimum.

KuCoin uses one validated contract list for turnover, quantity multipliers, tick sizes and entry permissions. Failed requests cannot renew a cached specification. A missing or unsupported contract loses entry permission while its last known units remain available for exits. After a change to a KuCoin multiplier, only the affected contract waits for a second matching snapshot before re-entry. Binance and KuCoin start the 600-second specification lifetime at the time of the request.

The turnover clock starts when the collector requests the 24-hour data. Reconnecting a price feed does not renew it. Binance polls every 300 seconds independently of ticker reconnects. KuCoin waits 60 seconds between refreshes and keeps the active streams on failed or empty contract responses. To allow one missed refresh plus network delay, discovery and both entry checks reject turnover older than 630 seconds on Binance or 150 seconds on KuCoin. Stale turnover alone does not stop price history or position exits. Missing KuCoin symbols lose entry eligibility immediately. A list that only removes symbols needs confirmation on the next valid refresh before the collector rebuilds the streams. `trading_ready` requires `volume_ready`, which means at least one positive, fresh turnover on each venue. In `/health`, each venue reports the age of its newest positive turnover in `volume_age_ms` and counts of positive values in `fresh_volumes` and `expired_volumes`.

Per-contract funding observations age from the start of the request. A late response cannot extend its own 30-second lifetime or replace a valid observation from a newer request. The settlement must still be in the future when the response arrives.

When a full L1 budget is waiting for paired depth, the log samples `Full L1 budget waiting for depth` at most once per route and strategy every five seconds. Each venue shows the previous subscription request flag and, if available, the exchange timestamp age in milliseconds, the local receipt age in milliseconds and the KuCoin Pro flag. These samples follow the check and can already include a newer update. They cannot establish an executable price.

Discovery uses the two per-contract funding rates together if both were refreshed within 30 seconds and their settlement times are still valid. Otherwise it keeps the two ticker rates for public discovery. If those rates show no material differential, a recently expired differential on a synchronized upcoming payment can use an idle public slot for a refresh. It provides no trading credit. The scanner rechecks the rates, settlement times and fee budget before scheduling private work.

The scanner skips new requests and signals for symbols under the existing seven-day loss quarantine. It loads the deadlines at startup and replaces them after settlement reviews. The reservation transaction checks the original journal again. Market snapshots, owned books and diagnostic followups remain available. The `pair_quarantine_rows_total` counter in `/health` counts excluded rows across ticks, including repeats.

The public depth watchlist ranks time-sensitive funding first and protects a stable EMA direction when available. For other EMA subscriptions it estimates the cost of crossing one tick on each venue, including all four fees, at the most favorable price ratio and notional allowed for the selected lot. The percentage uses the smaller entry notional, matching the stricter of the two stop checks regardless of venue order. Routes that would already exceed the stop buffer for every matching profile stay available as fallbacks. The fee estimates can change. After the ten-second replacement delay, a higher priority can replace a fallback even when its quoted margin is smaller. The last stable direction remains protected from unstable EMA routes. This ranking only orders public observations. It leaves entry checks and private preparation unchanged. After each scan, `public_l2_ranked_rows` counts all ranked public routes before the subscription limit and `public_l2_tick_cost_rows` counts the fallback subset. Their `_total` counters sum observations, including repeats. `public_l2_warm_pairs` counts retained public subscriptions.

Trading candidates and diagnostics share two concurrent slots per venue for fetching missing or stale books. The separate health checks do not use those slots. Diagnostics can start only while both are idle, leaving one available to trading candidates. Binance checks again for a fresh streaming book before sending the public request. The counters `binance_depth_candidate_scheduled_total`, `binance_depth_diagnostic_scheduled_total` and `binance_depth_skipped_fresh_total` distinguish scheduled work from requests avoided after a streaming update. Binance rate-limit handling includes HTTP status and headers even if the depth response has no valid JSON.

For a failed Binance depth refresh, `binance_depth_candidate_failed_total` or `binance_depth_diagnostic_failed_total` increases once. The separate `binance_depth_rest_failure_*` and `binance_depth_ws_failure_*` counters record causes for that same refresh. When a shared ban or weight limit blocks the fallback before transmission, `binance_depth_ws_skipped_limit_total` replaces the WS failure count. A successful WebSocket fallback increments `binance_depth_ws_recovered_total`. Successful refreshes count as published or superseded by newer data.

If both Binance responses are older than 750 ms, a preliminary EMA request can delay preliminary and diagnostic repeats for that symbol by up to 600 ms. Only a single active profile with a spread above the maximum funding basis uses preliminary EMA requests. A diagnostic failure delays only further diagnostic requests. A new Binance ticker or depth timestamp releases the delay immediately. Full EMA candidates and funding candidates remain eligible under the shared request limits. The scanner counts each pair of public books only once across live and retained diagnostic nominations. It keeps the original observation deadlines and order of priority.

The delay leaves streaming subscriptions and position supervision unchanged. On a quiet stream, a later diagnostic response may also refresh the shared quote later. The counters `binance_depth_near_double_stale_total` and `binance_depth_diagnostic_double_stale_total` separate the two request types. The counter `binance_depth_deferred_observations_total` counts scanner observations during the delay. Several observations can refer to the same request.

If the initial receipt times differ by more than 400 ms and the first book changed between reads, the scanner checks the new pair once. The replacement first book must remain current across the second read, and the same age and skew limits apply.

The preparation queue starts at most one job per second and can work on two different symbols at once. A pending job leaves the next free slot available for another symbol. Fee-only and full preparation for the same symbol never overlap. A full job refreshes any fee or funding observation that would expire for entry before the five-second retry deadline. The previous values retain their original deadlines. An initial fee probe uses the hourly cache. After handling full checks and initial fee probes, an idle slot can renew fees on an already prepared pair when either rate would lose entry coverage in the next five seconds. This uses the fee-only retry clock and leaves leverage and open orders untouched. The counter `candidate_fee_renewals_total` counts successful renewal jobs. Entry and reservation always require current data.

A public probe checks the two settlement clocks before a funding watch can use the private preflight queue. Ordinary public probes take priority over rechecks. Within each group, a route whose profile supports both the settlement window and a valid lot on current grids gets the first chance at a slot. Public ranking values both projected payments at their respective entry prices and uses the same cap on credit as the execution check. Other routes can still refresh when a slot is available. The counters `funding_probe_lot_ready_starts_total` and `funding_probe_lot_fallback_starts_total` count scheduled ordinary probes. When one rate needs a request and the other has less than three seconds left, an ordinary probe refreshes both in the same slot. The old observation retains its original expiry. A newer valid response from another task cancels the extra fetch if it arrives before the cache check. If the clocks disagree and one payment is inside the capture window, an idle public slot can recheck an expired schedule. A recheck by itself cannot authorize entry. A near-settlement route below the estimated four-fee floor can use an idle slot to verify fees without changing leverage. The scanner estimates the remaining funding credit after unwinding the actual quantity. The order of the candidates can change without restarting confirmation on another venue pair. At most one confirmed route per profile and symbol goes to the executor in a cycle.

Each book retains its source. A timely Binance depth frame already covered by a faster connection clears the slower connection’s backlog timer without replacing the book, changing its timestamps or waking the scanner. KuCoin rejects a Pro push time, matching time or REST snapshot time later than local receipt at millisecond resolution. A complete Pro snapshot may have an older last mutation, while a delta needs a fresh mutation time. For KuCoin, every entry price check requires the current Pro snapshot. A newer REST or Classic book invalidates that eligibility immediately. Other fresh sources remain usable for exits. Public depth warmup skips a usable Pro book and records which REST responses were published or superseded.

KuCoin Pro needs an initial snapshot before it can apply deltas. If a requested symbol still has no base after 10 seconds, the collector retries that subscription alone. Retries are at least 30 seconds apart for a symbol and 5 seconds apart across a session. A delayed but valid base is kept for subsequent contiguous updates. In `scanner_status`, `kucoin_pro_l2_waiting_bases` counts requested symbols awaiting a base. `kucoin_pro_l2_resubscriptions_total` counts pairs of unsubscribe and subscribe commands sent. Check incoming snapshots separately to confirm recovery.

The scanner confirms updates from the same books it priced. It checks that the first book was still current when it read the second. If the first book changed, it prices both legs once more and rejects a second change. A KuCoin Pro sequence advance counts as a change even within one millisecond. The full stop buffer is required at VWAP. Before reserving any orders the executor tests both rounded IOC prices at the initial movement allowance, then half, a quarter and zero if needed. Both limits must reach the last consumed level and pass the remaining budget and stop checks. This search happens locally and never resubmits an order. Closing quotes use each leg's remaining size and the receipt times of the exact snapshots that supplied the prices. The engine rechecks the first book after pricing the second, including the worst consumed price. A change discards both quotes and allows one retry. If depth is unavailable, the hard stop can still use fresh paired ticker prices read under the same locking rules as discovery. Profit taking and trailing stops require depth.

In `/health`, `scanner_status` separates public funding probes, funding basis failures, uncovered liquidation costs and ordinary EMA budget failures. Observation totals count repeated ticks. `entry_decisions.tightened_ioc_limits` counts times the price allowance was reduced before reservation. Check the execution journal for actual submissions and fills.

The entry transaction stages the trade and both orders, then rechecks local readiness, fees, funding clocks, fresh depth, both fixed IOC limits and the cost of closing. A failed check rolls back both intents before dispatch. The final check rejects confirmation older than 250 ms measured from the start of the scan. All candidates in that batch share a monotonic clock across queueing and SQLite work. The separate socket write deadline still starts at the journal claim. Look for `rejected_commit_*` in `entry_decisions`. Prices can still move between commit and execution. For successful reservations the engine log separates SQLite reservation time, each local dispatch start measured from the beginning of entry processing, and the time when both tasks finish. `submit_us` on a successful `SUBMIT_RETURNED` event measures the connector call before journal writes. It does not measure the exchange's fill time.

## Safety and accounting

Trade states are `ENTRY → OPEN → CLOSING → CLOSED`; `RECONCILING` means an exchange outcome is still unknown, and `CANCELLED` means no entry fill. Each leg tracks opened and closed base quantity separately.

`real-trader.db` is the execution authority:

- `trades`: visible state and PnL;
- `execution_plans`, `execution_orders`, `execution_observations`: durable intent and evidence;
- `funding_events`: unique attributed funding ledger records;
- `reconciliation_alerts`: integrity failures.

`vps-api.db` contains profiles, technical settings, and the persistent kill switch. SQLite WAL is enabled: back up databases through SQLite's backup API, not by copying only the main `.db` file.

Net PnL is actual price PnL minus actual fees and funding. `VERIFIED` means evidence was reconciled; pending or legacy rows must not be reported as exact results. Wallet-balance changes are not trading PnL.

The scanner and the final pre-commit check price the displayed depth of each entry side separately. Each side must cover the configured reserve in USDT and the corresponding number of coins at its own entry VWAP.

Binance and KuCoin entry orders have a common 250 ms budget from the journal claim to the start of each socket write. A queued entry cannot cross a reconnect. A proven local refusal before writing is a terminal rejection. If the socket actor has started the write, losing its response requires reconciliation by order identity. The queue deadline does not apply to reduce-only closes or to waiting for an exchange response after a write starts.

New entries are blocked across profiles during closing and reconciliation. A reduce-only order that provably never started a socket write is recorded as rejected. The supervisor checks the remaining owned quantity and waits at least 250 ms after a rejection on that leg, subject to connection readiness. A possible write with a missing response still requires reconciliation. If the exit remains stalled with a rejected residual for ten seconds, the bot persists a halt on entries while supervision continues.

Binance order polling reads fill status and quantity without waiting for fee history. Position management reserves fees until post-close settlement retrieves and reconciles exchange fills. The engine saves the reduce-only orders for a close and their `SEND_STARTED` events in one transaction before parallel dispatch. The event detail includes the exit decision for subsequent analysis. A fresh synchronized depth quote can price the exit even if the discovery ticker is stale.

The entry transaction stores one `ENTRY_CHECKED` event under leg A alongside both send intents. It records the exchange timestamps and estimated taker rates in A/B order, plus the VWAP and IOC valuations of the same books. Each valuation stores entry prices, spread, remaining budget, immediate net and worst unwind on leg A's notional before funding, and any estimated funding credit on the larger notional. For new entries, `worst_stop_pct` is the lower of the two worst-level percentages calculated against each leg's entry notional. Both must clear the configured stop at VWAP with the opening movement allowance, then again at the two tick-rounded limits. Swapping the order of the venue records cannot make a failing pair eligible. Position supervision and the original `worst_pct` still use leg A. Missing estimates are null. These diagnostics leave the original discovery signal and settlement totals unchanged.

The exit decision can include `exit_marks` for the intact, balanced position. These signed estimates record the best and worst fee-adjusted exit at VWAP and at the last consumed level on each exchange. They cover the first valuation of the open pair through the decision to close. Repeated polls can see the same prices. A restarted supervisor reports partial coverage. Neither these estimates nor forecast funding enter the verified total.

A KuCoin private stream fill requires unique matched trades covering the final volume and the submitted contract count. A missing, conflicting or partial report and a cancellation require an order lookup. Unconfirmed fees stay reserved. After both legs close, the risk check uses the executed amounts including any residual orders. A TP trigger that fails to clear costs counts as a failure and receives the risk cooldown. Startup restores unexpired close cooldowns from the journal.

Both funding captures and new EMA plans retain the next settlement time of each leg. This lets reconciliation detect an EMA exit that stalled past a payment on either venue. The reconciler bounds exposure from the order journal, including partial fills. A close confirmed before the relevant settlement needs no scheduled payment. For old plans with only the later time, both legs are known to have closed early if confirmed more than 60 seconds before it. If a leg may have crossed a settlement, missing evidence keeps the trade pending. The 90-second allowance covers ledger publication delays only. A successful fee refresh moves the trade from `FEES_PENDING` to `FUNDING_PENDING` until settlement succeeds.

## Configuration and operation

`trade_volume` is the target one-leg notional; leverage changes required margin, not notional. Spread, TP, stop, and slippage settings use percentage points; exchange fees use fractions (`0.0005 = 0.05%`).

Before entry, the engine requires valid profile settings, current instrument limits, balanced lot sizes, executable full-size L2, fresh private account state, confirmed leverage, free margin, no owned position/open order for the symbol, current fees, and a positive post-cost budget. A disabled profile blocks new entries but never stops supervision of owned positions.

`/health` reports process, market, private-account, order-lane, and trading readiness separately. A healthy process can still have blocked entries. `accounting_blocks` lists the affected profile and trade IDs, status and `blocked_until_ms`. `trading_ready` requires at least one active real profile with no recent unresolved settlement. A seven-day block expiring does not verify a payment. Manual close is a request to close confirmed owned exposure; acceptance is not proof that exchanges have filled it.

`shadow-books.db` is a bounded, passive L2 research log. Replay with:

```bash
scripts/replay_opportunities.py shadow-books.db \
  --run-config /path/to/config.json --settings-db vps-api.db
```

New samples include local receipt times and the cached funding schedule for each leg. Replay uses a 400 ms receipt-time skew budget. When the books include `kucoin_pro`, only a positive flag on the KuCoin book permits a simulated entry. Older samples cannot establish the source. `legacy_book_samples` counts older books that require exchange timestamps as a fallback. The `funding_capture` report counts candidates before confirmation and excludes forecast payments from PnL. Missing schedules cannot establish eligibility for funding capture. Simulated exits cover the EMA strategy only.

To model a rejected nomination, add `--diagnose-nominations-since-ms <unix_ms>` to the replay command. Each nomination has at most one `paper_trade`, starting at the first qualifying confirmation. The simulation assumes full VWAP fills, the original EMA baseline and the sampled fees. It bypasses the rejected stability or volume check, fee age and private readiness. It cannot verify funding blackouts or reconstruct price moves between observations. Check `max_gap_ms` before interpreting a result. An unresolved exit has null PnL. The simulation reads the shadow database and never sends orders.

### Continuous read-only evaluation

Use the last trade ID before observation as a fixed baseline. Run the observer under a separate process with read-only access to the three SQLite databases, no network access and a private writable output directory. Use a fresh directory per baseline and profile.

```bash
python3 -EsB scripts/arb_watch.py --db-dir /home/opc/core-node \
  --profile real-default --after-id "$BASELINE" \
  --output "$HOME/cex-arb-observe-$BASELINE/reports"
```

The observer checks the journal every 30 seconds. Add `--once` for one journal check. `status.json` and `report.md` contain the latest results. A ring of 168 hourly files stores recent snapshots. The observer stops after writing `verified-profit.json` when two or more balanced hedges have closed profitably, the total verified net for the profile is positive and all post-baseline trades are reconciled. This ends observation only. The trading engine runs independently.

- `arb_verified.py` cross-checks local receipts, quantities, costs and accounting totals. Losses and one-sided outcomes contribute to the total. Empty cancellations are excluded. The observer cannot independently retrieve missing exchange charges or reconstruct per-venue funding schedules that were never recorded.
- Replay starts at the end of the shadow log on each observer start. Restarting resets research counters and paper trades. The live audit always starts from the fixed baseline. The L1 hurdle uses the fee estimates available at capture. An observation can pass this hurdle and still fail the checks for executable depth, fee freshness or private readiness.
- The depth examples compare the best bid and ask sizes with the planned lot and the two volume-weighted entry prices. The observer retains up to six directions that reach the L1 hurdle or fall short by at most 0.10 percentage points. These examples require confirmed direction and fresh requested books. They may use estimated fees and do not authorize any orders.
- The diagnostic variant relaxes the stability and metadata checks. All observer models check full size at the rounded IOC limits. To confirm an entry or a profitable exit, both the venue update and local receipt must follow the decision within 250 ms on each venue. A packet already in transit at decision time cannot confirm a fill. Clock offsets can leave a result unknown. A gap over 750 ms invalidates a modeled exit. Missing data can hide losses or profits. Paper outcomes and projected funding payments never count toward the live result.

For an offline comparison of repeated entries after losing stops, run `python3 scripts/analyze_stop_reentry.py FILE --profile real-default --revision 6`. The module docstring describes the JSON fields. The comparison uses rounded entry limits and the baseline and costs stored in each plan. Missing verification times are assumed equal to close times. The analysis cannot predict what would have happened if an order had been skipped. It never changes live trading.

For the `real-default` profile, `arb_results.py` can mirror the report to a Linux desktop. It expects an SSH host with an existing trusted host key, an `opc` login, the above remote directory layout and `notify-send`. Set `ARB_OBSERVER_HOST` to the server IPv4 address in the local environment and run the following in the user session.

```bash
python3 -IsB scripts/arb_results.py --after-id "$BASELINE" \
  --output "$HOME/.local/state/cex-arb/after-$BASELINE"
```

The desktop process polls once a minute, marks stale results and notifies the logged-in user on the first winning hedge and on completion. When both events are first seen together, it sends one completion notification. The output directory holds the last report and delivery markers. Treat these reports as private trading history.

The shadow writer trims expired rows in each transaction. It can queue up to 12 batches. Before preparing each sample the engine tries to reserve one slot. If none is available it counts one skipped sampling attempt and moves on without reading or serializing the books. In `/health`, `scanner_status` includes `shadow_written_batches_total`, `shadow_dropped_batches_total` (queue), `shadow_failed_batches_total` (persistence) and `shadow_peak_queued_batches`. The observer counts gaps between recorded batches separately from missing or stale data for individual pairs. The desktop report distinguishes observer backlog from engine drops and shows frequent profile checks by pair separately from funding checks. The observer records the first, last and peak sample times for each pair, direction and profile result in ordinary samples. The periodic public ranking has its own sampling clock. A saved diagnostic nomination carries the original L1 quote at `nomination_ms`. Only its books are sampled at `recorded_ms`.

The shadow sampler reserves up to four of the existing 20 recording slots for tracking subsequent quotes. An `outcome_followup` record contains the venue and pair identifiers and the current books. It can value an existing simulated position and cannot start another one. Neither a retained pair nor a recorded quote requests market data or initiates a trade. A gap longer than 750 ms leaves the nomination outcome unresolved.

The `ema_next` and `tight_next` paper variants use a 0.50% minimum spread, 0.10 percentage point EMA deviation and per-leg limit movement capped at 0.05% and 0.025% respectively. Each venue must supply a new receipt and exchange update within 250 ms. The model tests each limit against that venue’s first new recorded quote. A one-sided opportunity is recorded as incomplete because its unwind cost is unknown. These models never update live settings. Changing the engine build or profile resets the research counters while preserving live results.

Each cap has two independent comparison variants. The `_converging` variant requires improvement of at least one tick in the cost of closing the same quantity over the confirmation window. The `_recent` variant checks whether the proposed entry would have reached the net target against two earlier synchronized books at full size. It samples up to five levels every two seconds across up to 48 pairs, ignores the last five seconds and limits the lookback to the shorter of the holding window and ten minutes. Missing history cannot confirm an entry.

For any positive simulated exit, the observer checks both closing limits against the first new venue quotes within 250 ms. Missing updates, a missed limit or a one-sided exit leave the outcome incomplete. Even a passed check is a paper estimate with no guarantee of fills. The desktop report separates verified costs and actual PnL from these comparisons and from exit signal estimates.

The observer keeps the public book samples it has already read for the last eight real trades in `trade-books/<trade_id>.jsonl.gz` under the report directory. Each file is limited to 12 MiB. The rolling buffer covers up to 50 seconds within 20 MiB and targets a window from 10 seconds before entry to 30 seconds after exit. Capture only covers available samples. A restart or completion before the next 30-second write can leave a gap. The `book_capture_errors` counter is independent of trade verification. Treat these archives as private because they identify which pairs were traded.

For verified balanced pairs the desktop report shows the short venue price minus the long venue price at entry and at exit in USDT per coin. The break-even exit gap subtracts actual net costs per coin from the entry gap. Older reports without a recorded short leg require one unique direction consistent with both gross and net results.

The desktop timing table measures the local interval between order creation and the first observation of its final executed quantity, excluding later commission updates. This includes transport and journal delays. Multiple attempts on one leg show the longest measured interval.

### Clearing history

Clear History archives completed and cancelled trades for an inactive profile without open positions. The API and performance reports read `visible_trades`. The execution journal keeps receipts, settlement checks, the rolling loss limit and the pair quarantine intact. Clearing history does not change exchange balances or reset trade IDs. New trades appear automatically.

## Development and deployment

Run Rust checks, tests, release builds, and Clippy in GitHub Actions only; do not build Rust locally or on the VPS. `.github/workflows/deploy.yml` checks every `fix/**` push and `main` PR, builds release artifacts once, and deploys only tested artifacts. Confirm the exact deployed SHA through `/health`.

Production services are `core-node`, `vps-api`, and `cloudflared`. Core data lives in `/home/opc/core-node/`; secrets are root-readable environment files (`/etc/core-node.env`, `/etc/vps-api.env`) and must never be committed, logged, or copied to the frontend.

For an incident, preserve the deployed SHA and binary hash, systemd logs, both SQLite databases, client/exchange order IDs, and exchange responses. Establish actual exchange exposure before restarting, rolling back, or issuing another close.
