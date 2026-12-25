# Upstream yfinance baseline

YFinanceKit is a native Swift implementation that tracks Python `ranaroussi/yfinance` for Yahoo Finance endpoint behavior and repair logic. It does not vendor or execute the Python package.

## Current baseline

- Swift package implementation: **0.2.0-dev.4**
- Upstream compatibility target: **yfinance 1.7.0**
- Upstream commit: `3d9d2f0cacb662bff689874cd6113bae3a30a885`
- Upstream date: **2026-08-26**
- Review date: **2026-10-30**

## Ported through the 1.7 cycle

- Yahoo cookie/crumb session handling for query1/query2 traffic, including basic and CSRF/consent strategies.
- No independently persisted crumb reuse across unrelated cookie sessions.
- ETF screener support and updated equity screener fields/values.
- Auth/subscription-cookie support.
- Valuation measures via fundamentals-timeseries instead of HTML scraping.
- GBp/ZAc/ILA repair restores caller-visible quote units after internal major-unit repair.
- Full fundamentals-timeseries financial statement key sets, including `FixedMaturityInvestments` and `EquityInvestments`.
- Long fundamentals request fallback to 60-key chunks. Swift additionally tolerates individual empty chunks when other chunks contain valid data and refuses to fan out chunk requests on Yahoo rate-limit/auth backpressure.
- Structured failure classification for rate limits, authorization failures, server failures, transport failures, malformed data, and Yahoo API errors.
- Price-repair architecture covering reconstruction, 100x unit anomalies, unit switches, bad splits, corporate-action adjustment repair, OHLC normalization, finer-interval reconstruction, and repair-depth limiting.
- Read-only history-integrity diagnostics for malformed OHLC, duplicate/non-monotonic timestamps, negative volume, non-finite values, and classic 100x unit jumps that survive processing.
- History metadata follows yfinance 1.7 / PR #2922: fetch `5d`/`1d` core metadata first and only request `5d`/`1h` with pre/post data when `tradingPeriods` are explicitly requested; failed optional enrichment preserves the valid daily metadata.

## yfinance 1.7.0 release deltas

- PR #2922 history-metadata lazy loading: core metadata comes from daily chart data; Swift exposes async `includeTradingPeriods` opt-in because network I/O cannot safely hide behind a synchronous JSON subscript.
- PR #2953 cookie/crumb resilience: query1/query2 requests that declare `requiresCrumb: false` opportunistically use the shared Yahoo crumb, but transient bootstrap failures, crumb rate limits, or an unavailable crumb can degrade to a crumb-less target request. A real target 429 remains terminal, preserves `Retry-After`, and does not trigger session refresh. Python's per-request proxy preservation fix is not applicable to the injected `URLSession` transport.
- PR #2958 plus follow-up `5c1f64e`: stock-split and unit-switch repair validate candidate ranges using aggregate denoised volume rather than one boundary pair, count only positive volume toward the sample budget, expand into neighboring ranges/gaps for short candidates, use the relaxed `0.2` volume-unit-change threshold coefficient, and treat missing usable local volume as insufficient evidence rather than a veto.

## Selected post-1.7 upstream fixes

- yfinance 1.8.0 PR #3015: bounded multi-ticker calendar via `YFTickers.calendarResult` and `getCalendar`. Swift returns per-symbol Yahoo JSON rather than a pandas table and reports failures separately in the detailed result, retaining valid empty calendars. This is a targeted port, not a blanket compatibility bump.

- PR #3027 GraphQL ticker news: Yahoo retired `/xhr/ncp`; Swift now uses Yahoo Finance's Nexus GraphQL list endpoint with the required `x-yahoo-cg-client-name: finance` header, locale-aware list slugs, bounded cursor pagination, AssetError filtering, and normalization back into the existing `data.tickerStream.stream` envelope so callers remain source-compatible.
- PR #3029 lookup cache recovery: malformed or transient lookup responses returned under best-effort error suppression are no longer cached as valid empty results. A later request can recover, while genuinely valid empty Yahoo responses remain cacheable.

## December 2026 review: yfinance 1.9.0

Reviewed the 1.8.0 and 1.9.0 release deltas and relevant merged changes against
Swift main at `14ff2383452a38c6c6aabb08662945739d6cf8e2`.
Upstream 1.9.0 is `76a51077463d0d493fd11c6dfb5790d26c01f5c3` (2026-12-17).
The original package and compatibility identifiers remain unchanged until local
verification. The reviewed-upstream constants are descriptive, not a release claim.

**New targeted ports in this candidate:**

- #3102: `DividendPerShare` uses `EQNN0_12M/3M/TTM` in the typed statement
  request, preserving existing legacy values and the normal/chunked path.
- #3096 follow-through: session-aligned 30-minute bins select the earliest
  regular session for each exchange-local date, falling back to current regular
  trading period if historical session metadata is absent.
- #2989: repaired `max` 3-month history anchors quarter labels to the first
  observed month, YTD to January and other requests to the current
  exchange-local month, preserving daily reconstruction and actions-disabled behavior.
- #3043: earnings-date HTML requests use the exact limit; offset is handled by
  the provider, not applied a second time locally.
- #3013: weekly live rows merge only inside the same exchange-local ISO week.
- #2988: calendar response and request keys are committed after successful
  decoding; most-active query cache keys include market cap and respect force.
- #3091 follow-through: explicit history clipping retains only possibly
  overlapping higher-interval bars and clips corporate actions to the window.

**Already covered or structurally different:**

- #3071/#3072/#3073, #3080/#3086, #3076, #3047/#3044, #2968, #3077,
  #3048/#3064/#3075 are addressed by prior merged ports (see YFinanceKit PRs
  #7–23). The Swift implementation retains FastInfo rather than following
  Python-only #3088 deprecation; the raw legacy financial getters are separate.
- #3074 and #3040: raw ticker calendars retain Yahoo earnings estimate boolean
  and date epochs; no server-local datetime conversion. #3038: Swift calendars
  distinguish nil from an actual Unix epoch Date.
- #3078: history itself does not make a pre-flight ticker timezone request;
  metadata arrives with the chart. Separate explicitly requested timezone
  lookup is not the Python history path.
- #3041: absent intraday tradingPeriods are optional and do not trigger indexing
  errors; #3053: Swift groups only existing 15-minute bars.
- #3035/#3005: corporate actions are separate typed events, accumulated into
  rows by kind, so capital-gains are summed and an unavailable split is not
  destructive to dividends. #3000: rounding only affects price bars.
- #2979/#2981/#2984: KWF factor, correct FX symbol for USD dividends conversion,
  and 60m/1h reconstruction equivalence already present.
- #2983/#2982: the scrape path does not cache by limit only or use a pandas
  Series index, so those Python bugs do not translate.
- #3050/#3055, #3056/#3032, #3052, #3059 and #3054: native Swift
  numeric query operands/arrays/Date and the absence of Python dependency and
  pandas indexing machinery remove the specific Python implementation issues.
- #3039 and #3051: market status and insider dates are raw JSON in Swift;
  implicit conversion to Python datetime is intentionally not reproduced.
- #3066/#3079/#3067: Foundation URLSession cookies and file-backed string
  caches differ from curl_cffi cookie expiry and SQLite storage. No direct
  transplant of Python pickle/JSON cache handling or timestamp heuristics.
- #3093: the Swift range API sends `range=max` directly and does not reject
  the returned `validRanges` list. Yahoo live coverage should still be tested.

**Open follow-ups:** #2990 split-like unexplained level-shift repair is not
fully equivalent. The upstream algorithm compares persistent daily price
jumps with aggregated 1h data, rejects real price moves, requires agreement
of daily/intraday OHLC ratios and inverse volume evidence, and then runs a
substantial refactor of the split/unit-repair engine. Porting it without Swift
execution and positive/negative parity fixtures risks silently rewriting real
crashes/splits. Leave this high-consequence algorithm change for a separately
verified patch rather than making a heuristic-only repair. #3019's
integer concurrency cap has no exact Swift facade equivalent yet (existing
threaded APIs use Bool); legacy raw `incomeStmt()` and table convenience
retrieval still use quoteSummary rather than the typed modern fundamentals
pipeline. Exact pandas formatting and optional Python inputs are out of scope.

The upstream dev branch was also compared to main: its newer date-truthiness
fix preserves Unix epoch zero for Python date parameters (Swift's typed Date
range does not test timestamp truthiness), and its pandas concatenation
simplification is not applicable. No extra dev-only behavioral port is needed.

**Validation:** offline fixtures were added for the new behavior, but SwiftPM
and strict-concurrency execution require an available Swift toolchain. The
static source gate and diff checks do not establish build/test/live parity.
Automatic Actions remain disabled and no app pin or stable release changes.

## Swift hardening beyond direct parity

- `YFRequestCoordinator` centralizes bounded concurrency, transient retry with jitter, shared 429 cooldown, and diagnostics.
- `YFResilientClient` provides single-flight quote/history/metadata/financial/info requests plus stale-while-revalidate quote/history caches.
- `YFClock` and `YFJitterSource` make retry/cooldown behavior deterministic in offline tests.
- `YFHistorySeries.hardened()` adds conservative post-repair bounded-interior 100x correction and invalid high/low normalization.
- `safelyRepairedHistory(...)` provides a #2927-style safety valve: when the legacy engine marks a suspiciously large fraction of a table, Swift makes one raw comparison request and only replaces the result when the raw series proves a bounded interior 100x/0.01x block.
- Start/end resilient history trims corporate actions to the exact half-open request window.
- Explicit Yahoo UTC and exchange-timezone date helpers avoid device-local timezone interpretation.
- JSON non-finite values and unsafe integer conversions fail safely rather than reaching trapping conversions.
- `YFTickers.infoResult(...)` provides bounded best-effort multi-symbol metadata with isolated per-symbol failures.
- Session regression tests cover DNS-blocked `fc.yahoo.com`, concurrent crumb callers, 200-OK HTML/garbage crumb bodies, crumb-bootstrap degradation, and target-429 no-refresh behavior.

## August 2026 upstream PR review

### PR #2927: genuine partial 100x blocks / unit-switch revert

**Relevant.** The Swift legacy unit-switch engine also models a single breakpoint and can scale an entire prefix/suffix. We did not copy the Python implementation into the giant client remotely. Instead:

- bounded interior-block detection was added with offline tests
- a heavily-repaired-result/raw-series comparison safety valve was added
- a future local/surgical core edit can move the invariant directly into the legacy engine after full Swift tests

### PR #2947: calendar event epoch local-timezone bug

**Behavior adopted, Python implementation not applicable.** Swift generally retains Yahoo JSON rather than calling Python's naive `datetime.fromtimestamp()`. Explicit `YFYahooDateSemantics.utcDateString(...)` now documents/tests that Yahoo calendar epochs are UTC instants.

### PR #2948: custom-period window timezone/event bounds

**Partially applicable.** Swift callers pass `Date` instants rather than Python custom-period strings, so the local-time parser bug does not map directly. Exact start/end event trimming was added to resilient history so actions outside the requested half-open interval cannot leak into the result.

### PR #2899: redundant timezone request for range history

**Already structurally avoided.** Swift range history requests the requested chart directly and receives timezone metadata in that response. It does not need Python's pre-flight timezone lookup merely to parse range strings.

### PR #2883: null/empty calendar and SEC filing results

**Already structurally safer.** Swift's JSON accessors use optional chaining/default empty values on these public paths. Null/missing nested objects do not produce Python-style `TypeError`/`KeyError` crashes. Adversarial malformed-data tests cover the general invariant.

## Intentional Swift differences

- Swift returns native value/table models instead of pandas DataFrames.
- The URLSession transport cannot reproduce `curl_cffi`'s browser TLS/HTTP fingerprint impersonation. Cookie/crumb correctness, bounded request volume, and conservative backpressure handling are therefore more important in Swift.
- Swift does not implement Python's arbitrary custom-period string parser, so several pandas/datetime-only bugs do not map directly.
- Calendar endpoint values are kept as Yahoo JSON until callers format them, avoiding Python's implicit local-time conversion path.
- Automatic GitHub Actions and Dependabot are intentionally disabled; verification is manual/local before app pin or release changes.

## Known remaining gaps / deliberate follow-ups

- The #2927 protection currently lives at the resilient/safety layer. Moving the bounded-block invariant directly into the private legacy repair function still requires a locally compiled surgical core patch.
- Python yfinance 1.7 rewrites some Yahoo error text when a user asks for 30m data but the internal fetch uses 15m. Swift still surfaces the Yahoo description from the internal request without that user-facing annotation.
- Full strict-concurrency and SwiftPM/Xcode verification should still be run before tagging a stable YFinanceKit release or advancing `nommminal`.

## Upstream watch

High-signal upstream changes to networking, Yahoo schemas, price repair, fundamentals, calendar/timezone handling, quotes/options, or screeners should be reviewed against this file and ported deliberately rather than by copying Python implementation details blindly.
