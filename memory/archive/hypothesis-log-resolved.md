# Hypothesis log — resolved entries

Moved verbatim from `memory/hypothesis-log.md` on 2026-10-05 to shrink the read surface.

## Resolved

<!-- Move entries here with the outcome and the date. Keep them: a hypothesis that turned
     out wrong is the most useful kind of record, and deleting it invites re-litigation. -->

_None yet — this log was created 2026-08-08._

### H1 — [RESOLVED 2026-08-08 — position accepted with the counter-position's guardrail] Extending the present-empty coercion to all late-wave OpenMeteo feeds is safe
**Position**: The `data_fetcher` present-but-empty → `None` coercion applied to the two buurt feeds (`ad008df`) can be extended to `demand_weather_forecast`, strategic weather/solar, and `offshore_wind` without losing a real failure signal, because a 0-point feed is strictly less informative than an absent one either way.
**Counter-position**: Those feeds are closer to Augur's consumption path than buurt is. Silently downgrading them to `'info'` could mask a sustained outage the way #38 was specifically built to prevent.
**Method**: Decide between the three options written up in `memory/work-items/present-empty-guard-rollout.md`. The #38 streak-counter mechanism (`data/_upstream_empty_streak.json`) already exists and is the obvious middle path — coerce, but escalate after N consecutive runs.
**Status**: Issue #42 open, work item written, decision pending. Not started.
**Review by**: 2026-09-01, or sooner if a late-wave timeout aborts a publish.
**Outcome (2026-08-08, commit `7ff9623`)**: Neither position won outright, which is why the entry was worth writing. The coercion was extended to all six feeds (the position), but **time-boxed** to two runs before the completeness gate is allowed to fail loudly (the counter-position's objection, that these feeds sit closer to Augur than buurt does and could mask a sustained outage). The deciding evidence arrived after the entry was written: run `30838120578` showed every offshore location timing out at once, so "only buurt has ever failed this way" stopped being true. Residual risk, unchanged: the escalation branch has never fired in production. See `memory/work-items/present-empty-guard-rollout.md`.

### H3 — [RESOLVED 2026-08-08 — counter-position was right; built the third option] Committing the shape sidecar before the drift tripwire would let volatility self-classification work as designed
**Position**: `derive_volatile_feeds()` cannot learn from a run that fails, because the tripwire (`collect-data.yml:119`) precedes the commit step (`:149`) and a failing run commits nothing. Committing the sidecar *before* the gate would close the loop, so a recurring transient self-classifies after its second occurrence instead of never.
**Counter-position**: Committing pre-gate means a drifted (possibly genuinely broken) shape enters the baseline, so the *next* run diffs against a bad reference and the break becomes the new normal — precisely the silent-drift failure the fail-mode flip was introduced to end on 2026-06-10. A separate learning-only record, not the gate's baseline, may be the right shape.
**Method**: Prototype against the committed history of `ned_production` / `wind_forecast`, whose 08-03 drift is the known-good test case. Check whether a "would have been classified volatile" replay reaches the right verdict without the baseline poisoning above.
**Status**: Filed as a GitHub issue 2026-08-08. Not started — this needs the engineer's judgement on the baseline trade-off before any code.
**Review by**: 2026-09-08, or immediately if the tripwire fails again on a transient.
**Outcome (2026-08-08)**: The position's *mechanism* was wrong and the counter-position's objection was decisive — committing the sidecar pre-gate really would poison the baseline. The entry's own closing line ("a separate learning-only record, not the gate's baseline, may be the right shape") turned out to be the answer, so the fix was built that way:
- `data/_shape_observations.jsonl` — append-only, one compact line per run (feed → `shape_hash`, plus `schema_version`), written by `data_fetcher` every run regardless of outcome, capped at 400 lines.
- A new workflow step commits **only** that file, placed *before* the tripwire, so the gate's `git show HEAD:data/_shape_signatures.json` still resolves to the previous baseline.
- `derive_volatile_feeds()` prefers the log and falls back to the sidecar's git history when it holds <2 records.
- Backfilled 75 records from existing sidecar history so the classifier behaves identically from day one rather than going blind for two runs.

**Verified in production 2026-08-09**, dispatched run `31297706013` — the first to execute the new step. Commit `b94b9c5` (pre-gate) contained exactly 1 file, the `.jsonl`, with zero occurrences of `_shape_signatures.json`; the baseline advanced only afterwards in `04c201d`. Log grew 76→77; both jobs green; Pages deployed. The ordering that makes the whole thing work — observation, then gate, then baseline — held exactly as designed. #43 closed.

**Honest limit, worth keeping:** the fix is **prospective only**. The backfill reproduces the same classification as before, because it is rebuilt from the same committed sidecars that never contained the failing runs' drift. The 2026-08-03 `ned_production`/`wind_forecast` observations are gone for good. What changed is that the *next* occurrence gets recorded instead of discarded — verified by simulation: appending one drifted record flips `ned_production` to volatile, where previously no number of failing runs ever could.

### H5 — [RESOLVED 2026-08-09 — accepted by the maintainer, with retuned triggers] Git-as-archive remains viable until the repo approaches ~1 GB (#9)
**Position**: Deferring the storage migration is correct; `data/` growth is linear and predictable, and the monthly archive to `05. Data/` bounds the working set.
**Counter-position**: Clone time and Actions checkout cost degrade well before the 1 GB headline number, and the migration gets harder the longer it waits.
**Method**: Record `git count-objects -vH` size at each monthly archive. If growth is superlinear, or checkout time in the daily run exceeds ~60s, re-plan.
**Revisit trigger**: repo > 700 MB, or daily-run checkout > 60s.
**⚠ TRIGGERED 2026-08-08 — both clauses, on the first check after this entry was written:**
- `git count-objects -vH` → **size-pack 797.09 MiB** (threshold 700 MB), `.git` 799 MB on disk.
- Checkout step in run `31199044747` (08-07, a *successful* run) → **101s** (threshold 60s). That is ~half the total wall-clock of a healthy 3m26s collect, spent before any data is fetched.
- `data/` now holds **4,974** JSON files; MEMORY.md's #9 note said 3,909 as of 2026-06-14 — ~1,065 added in eight weeks.

The position above ("deferring is correct, growth is linear and predictable") is the part now in doubt: 1 GB is roughly one quarter away at this rate, and the *cost* the threshold was proxying for — checkout time — has already arrived. Not resolving this here; it needs the engineer's call on #9. What changed is that it is no longer a someday problem.

**Follow-up measurement, same day — this reframes the fix and kills the obvious one.**
The intuitive mitigation is to bound `fetch-depth` in `collect-data.yml` (currently `0`, "all history for all branches and tags"). **Measured: it does nothing.** A local depth-250 clone is 784 MB against 792 MB for a full clone, with no time saved. The reason:

| | |
|---|---|
| `data/` timestamped archive | **1,029 MB, 4,947 files** |
| `data/` current copies | 3.9 MB, 27 files |
| everything else (code, docs, memory) | 9.5 MB |

The files are **write-once**: 5,163 blobs reachable from HEAD's tree against 1,187 commits, so there is almost no churn and truncating history frees almost nothing. ~99% of the repo is the archive *at HEAD*, not in history.

Consequence for #9: the two mitigations are not independent, and neither works alone. `fetch-depth` alone is void (blobs are reachable from HEAD). Deleting old files alone leaves `fetch-depth: 0` still pulling all history. **Moving the archive out of the repo, and only then bounding fetch-depth, is what makes checkout cheap** — and it does *not* require the history rewrite previously assumed, because unreferenced history you never fetch costs nothing at checkout time. That is a substantially cheaper path than "migrate or rewrite" and should be weighed before either.

Also note `derive_volatile_feeds()` needed ~86 commits of sidecar history for its 60-commit window. **No longer true after #43** — it reads a working-tree file, and the tripwire itself only needs `git show HEAD:`, i.e. depth 1. So a shallow checkout became possible as a side effect of #43.

**Maintainer decision, 2026-08-09 — ACCEPTED, do not re-raise.**
Git-as-archive is kept deliberately. The reasoning is *storage*, not speed: GitHub provides durable, free, versioned hosting for the collected dataset, and that is a feature of the current design rather than an accident to be engineered away. The 101s checkout is explicitly acceptable at current volumes.

This closes the question the follow-up measurement opened. The migration work in #9 stays on the backlog as a someday item, not a pending decision.

**The old triggers (700 MB / 60s checkout) are retired — they fired on exactly what has now been accepted, and a check that re-derives an accepted non-finding every session is the "cries wolf" failure this framework exists to catch.** Replaced with the constraints that would genuinely change the answer:

- **Repo > 4 GB.** GitHub's guidance is a soft recommendation around 1 GB and a strong one around 5 GB; 797 MiB today, growing ~1,065 files / 8 weeks. Crossing the soft line is a nag, not a failure, so it is not the trigger — approaching the strong one is.
- **A push or clone actually fails**, or GitHub contacts the account about repo size.
- **Checkout exceeds ~50% of total run wall-clock** on a run that is otherwise healthy. Today it is ~70% of a 2m23s run, which sounds alarming and is not — the run is short. The signal is only meaningful if the *absolute* cost starts blocking the daily window.
- **A second consumer needs the archive** (an ML job, a dashboard) and cannot afford a full clone. That changes the cost/benefit rather than the size.

Nothing else here needs revisiting. If a future audit surfaces repo size again without one of the above, the correct response is to close it citing this entry.

### H9 — [RESOLVED 2026-08-08, position confirmed] The `cryptography<44` pin will block a venv rebuild on current Python
<!-- Renumbered from H6 on 2026-08-31: the 2026-08-14 session opened a SECOND H6 (MEMBER_MAPPED_FEEDS) without noticing this one, and the collision made every bare "H6" reference ambiguous — including two live source comments. The live entry keeps H6 because `scripts/detect_schema_drift.py` and `collectors/_entsoe_shared.py` cite it; this resolved one moved. -->
**Position**: `requirements.txt` pins `cryptography>=41.0.0,<44.0.0`, an upper bound that predates Python 3.13/3.14. The venv is uv-managed on 3.12.13 while the system interpreter is 3.14.4, so anyone recreating the venv from system Python lands on an untested combination, and `cryptography` — the AES-CBC/HMAC dependency named in Hard Constraints — is the most likely thing to fail to resolve or build.
**Counter-position**: The pin is deliberate and nothing forces a rebuild; uv reproduces 3.12.13 from `pyvenv.cfg`, and CI pins 3.12 explicitly in both workflows. This may be a non-problem that only bites on a machine migration.
**Method**: `uv venv --python 3.14 && uv pip install -r requirements.txt` in a throwaway directory. If it resolves, raise the bound and add 3.13/3.14 to `test.yml`'s matrix (currently `['3.12']`, a single entry, so nothing tests above 3.12). If it does not, record the floor explicitly — there is no `requires-python` declared anywhere today, so "we support 3.12" is convention rather than something enforced.
**Revisit trigger**: any venv rebuild, a machine migration, or Dependabot proposing a `cryptography` major bump.
**Outcome (2026-08-08) — confirmed, and fixed:**
- On 3.14, `<44` resolves to `cryptography` 43.0.3 → `cffi` 1.17.1, which ships **no 3.14 wheel**. uv falls back to a source build and dies on `fatal error: ffi.h: No such file or directory`. So the pin did block a rebuild, exactly as posited.
- Unpinned on 3.14 resolves cleanly to `cryptography` 50.0.0 + `cffi` 2.1.1 (prebuilt wheels), and `SecureDataHandler` round-trips correctly on 3.14.4.
- Raised the bound to `<51.0.0`. Validated on the **production** interpreter (3.12): resolves to `cryptography` 46.0.0, full suite **714 passed**. This also lifts a security-sensitive dependency that was seven majors behind, which matters more than the version-skew question that started this.
- **Did NOT add 3.13/3.14 to `test.yml`'s matrix.** `memory/project_actions_optimization.md` records that 3.13 was deliberately *dropped* on 2026-03-30 to save ~90 min/month after the account hit the 3,000 min/month GitHub Actions limit. Re-adding it would silently reverse a live cost decision. The floor stays convention-enforced rather than matrix-enforced; if that becomes unacceptable, the cheap fix is a `requires-python` in a `pyproject.toml`, not a second CI job.

### H11 — [RESOLVED 2026-10-06 — holds, with a per-member tolerance] The span check's derived expectations hold in production (tracked: #53)
**Position**: `MIN_SPAN_OBSERVATIONS=10` and `MIN_SPAN_AGREEMENT=0.6` separate "this member's span legitimately varies" from "this member lost days", with no false alarms on the scheduled run. Basis: 30 vintages of every published feed measured 2026-09-04. The two genuinely-growing series (`market_history` carbon_eua 13%, gas_ttf 30%) sit far below the floor and correctly get no expectation; everything else sits at 77-100% and gets one. 0.6 falls in an empty band — nothing measured between 30% and 77%.

**Counter-position worth holding**: the 77-87% band is entirely day-ahead-dependent members (`entsoe` 77%, `load_forecast` 80%, `nordic_hydro` 80/87%). Their minority readings are pre-auction runs. If the scheduled run ever drifts earlier, or an upstream publication time moves, those members flip to alarming every day — a recurring false alarm, which is how an alarm stops being read. The floor protects against *deriving* a wrong expectation; it does nothing about a *correct* expectation the run can no longer meet.

**Method**: after ~15 scheduled runs (enough for `MIN_SPAN_OBSERVATIONS` plus headroom), read `data/_span_shortfalls.json` history and the `span-shortfall` issue. Three outcomes: (a) no alarms and `members_with_expectation` climbing toward `members_checked` — position holds; (b) alarms only on manual pre-auction dispatches — expected and already suppressed, since the alert is gated to `github.event_name == 'schedule'`; (c) a member alarming on scheduled runs with no real loss — the expectation is wrong for that member and it needs a per-member override, not a global threshold change.

**Do NOT resolve this by loosening the threshold.** A global loosen buys silence on the false alarm and blinds every other member. Case (c) is a per-member problem and wants a per-member answer.

**Review by**: 2026-09-25, or immediately if the `span-shortfall` issue opens on a scheduled run.

**Data point 2026-10-06** (not a resolution): the 10-05 run `37381385635` reported 14 short members on #83. Cause established — the cron started 22:16 UTC, past Amsterdam midnight, so every day-ahead member carried only 10-06 (gotcha log 2026-10-06). That shortfall was a TRUE positive, not a bad expectation. Whether #83's earlier comments were too is still unchecked.

**Known inert period**: the check reports `checked=false` ("not verified") until 10 observations with spans accumulate. First span-bearing observation was 2026-09-04, so it cannot judge anything before ~2026-09-14. A clean result before then means nothing was verifiable, and the reporter says so.
**Outcome (2026-10-06)**: The Method was run against #83 and the last 30 observations. Outcome (c) applied to two members only. `gas_storage` (root) was 7 of 8 on 09-11, 09-14, 10-03 and 10-04, because GIE publishes its newest day late. `market_proxies` `gas_ttf/history` was 24 of 25 on every Sunday, because there is no weekend trading. Both get one day of slack in `SPAN_TOLERANCE_DAYS` (`utils/span_signature.py`), and no global threshold changed. Replaying the last three observations: 10-03 went from 1 shortfall to 0, 10-04 from 2 to 0, and 10-05 kept all 14, which were real (the late-cron day roll). Day-ahead members get no slack, and a test asserts it. **Do not add slack for a day-ahead member**: that is the #51 loss this check exists for.

### H4 — [RESOLVED 2026-10-06 — flat override chosen by the maintainer] `STALENESS_OVERRIDES` with a weekend-spanning floor fully fixes the weekend `error` (#36)
**Position**: Adding `market_proxies` / `market_history` at ~96h (matching `gas_storage`) removes the spurious weekend `error` without hiding a real market-data outage, because a genuine outage exceeds 96h by Monday.
**Counter-position**: A fixed floor is the same shape as the 48h threshold it replaces — cadence-blind. A long weekend or exchange holiday could still trip it, and 96h is late enough to delay noticing a real outage by a day.
**Method**: Weekday-aware staleness (skip non-trading days) is the principled fix; the flat override is the cheap one. Compare against a month of committed `market_*` files before choosing.
**Status**: Issue #36 open since 2026-06-14. Recurs every weekend, non-blocking.
**Review by**: 2026-10-01 — low urgency while it stays non-blocking, but it erodes the meaning of `overall_status=error` every single week.
**Outcome (2026-10-06)**: The Method was run against the committed September quality reports. The Sunday runs (09-06, 09-13, 09-27) set `overall_status=error` on `market_proxies` and `market_history` at 66.0–67.5h, and the Mondays were clean. Both feeds now have a 96h entry in `STALENESS_OVERRIDES`, matching `gas_storage`. Accepted costs: an outage that starts on a Friday is first flagged on Tuesday, and multi-day exchange holidays such as Easter still go past 96h. The trading-day-aware fix stays available if that matters.

## Dormant (moved 2026-10-06 — reopen on the trigger in each entry)

### H7 — The diagnostic-key exemption must apply across the tripwire, not only member drift (#45)
**Status**: shipped 2026-09-21 (`prune_diagnostic_keys`, `_partition_diagnostic_only`, diagnostic-blind observation records `pruned_hashes` + `feeds_pruned`). Blind evidence applies per feed only once every record in the 60-run window carries it; until then the old raw-hash behaviour stands.
**Review by**: 2026-11-20 — confirm `grid_imbalance` survived a TenneT wobble without being classified volatile. Precondition for H6's registration and #79.
**Dormant 2026-12-08**: the 60-run observation window (10-08 → 12-08) is now 60/60 diagnostic-blind (`pruned_hashes: true`), so blind evidence applies. `grid_imbalance` is not in `derive_volatile_feeds()`'s set; its raw and pruned hashes were each one value over 59 records (one run absent). No TenneT wobble occurred in the window, so the review's actual question (does it survive one?) stays unanswered in production; unit tests cover the mechanism. Reopen on the next `grid_imbalance` diagnostic-key flip.

### H6 — A declared `MEMBER_MAPPED_FEEDS` set plus member homogeneity is a sufficient discriminator for member drift (tracked: #44)
**Position**: The member-drift downgrade (2026-08-14) is safely bounded by two gates: the feed must be declared member-mapped, and every member on both sides must share one signature. A feed that keys `data` by field name is rejected by either gate, so the tripwire keeps failing on real unversioned breaks while a dropped location warns.
**Counter-position**: The declared set is a hand-maintained registry keyed on a feed identifier, and this repo has two recorded incidents of exactly that shape drifting out of sync (`DATASET_MISSING_SEVERITY`'s three parallel severity lists; `collect-data.yml`'s two publishable-feed lists, where `nordic_hydro` was added to one and not the other). A sixth member-mapped feed added later, and not registered, silently reverts to publish-blocking on its first dropout — the 2026-08-14 failure again, with the fix already in the tree. Homogeneity does not save it: it is a *necessary* condition that gates nothing on its own, since an unregistered feed never reaches it.
**Method**: The registry is only checkable against reality by asking, per published feed, whether its `data` keys are locations. That is derivable — `data_fetcher` knows which collectors were constructed with a `locations=` list. A startup or CI assertion that every feed whose collector took `locations=` is either in `MEMBER_MAPPED_FEEDS` or explicitly excluded would make the set self-maintaining, the way `derive_volatile_feeds()` did for volatility. Until then this is a hand-maintained list and should be read as one.
**Status**: Shipped 2026-08-14 with the registry hand-written (5 feeds). The self-maintaining version is not built.
**2026-08-30 — trigger fired; counter-position NOT confirmed, and the registry turned out to be the wrong lever.** Four collectors gained per-member delivery tracking (`collectors/_entsoe_shared.py`), producing five zone-keyed feeds — the "new per-member feed" case. All five were checked with `classify_data_member_drift` against the live sidecar rather than assumed. Only `nordic_hydro.json` is eligible at all: `generation_mix.json` and `wind_forecast.json` return `None` (non-homogeneous members; member map two levels down), and `load_forecast.json` / `generation_forecast.json` short-circuit as CRITICAL_FEEDS. So homogeneity did far MORE gating than the counter-position credited — four of five were rejected by it, not by the registry, and the hand-maintained list was never the binding constraint. Note also that H6's **Method** would not have found these: it proposes deriving membership from collectors constructed with `locations=`, and all four take `country_codes=`.
**And registering the one eligible feed would have been a net regression**, which is the real finding. Declaring a feed also strips it from `derive_volatile_feeds()`. Registration rescues only a member-SET change; the likelier drift here is `metadata.collector_quality_issues` arriving while both zones are present, which classifies `None` and hard-fails. Unregistered, that flip fails once, seeds a second hash, and self-classifies volatile thereafter. Registered, it would abort the publish every run forever — `nordic_hydro` has exactly one hash across 97 observations, so the hazard is latent rather than absent. Deferred pending H7, which is its precondition. The reasoning is recorded in full in `scripts/detect_schema_drift.py`.
**Review by**: 2026-10-01, or immediately when a new per-member feed is added — that is the moment the gap bites.
**Status 2026-10-06: DORMANT** (maintainer decision). There are no more review dates. It reopens when a new per-location feed is added, which is the moment the hand-kept registry can go stale.

### H8 — Merging all timestamp-map records (instead of sampling one) ends the sampled-record false-positive class, without needing the diagnostic-key exemption generalised
**Position**: The 2026-08-23 `load_forecast` failure was the sampled-record defect the tripwire's own comments had documented since June, firing for the first time on a CRITICAL feed it could not downgrade. Merging every record into the `value_shape` (`_merge_signatures`) makes the fingerprint order-independent, so intra-day completeness variance can no longer masquerade as a schema break — a field gone from *every* record still drifts, a field gone from some does not.
**Counter-position**: The merge is lossy in the tolerant direction: a field surviving in even one record is "present", so a partial removal (191 of 192 records) no longer drifts, and a genuinely removed field is only caught once it leaves the rolling window. That boundary is the FMEA gate's job, not the fingerprint's — but if the DQ gate is itself blind (see the `ned_production` silent-skip gotcha), the union removes the tripwire's last sight of partial-availability drift without a replacement.
**Method**: Watch the next ~10 scheduled runs: if a partial upstream gap no longer aborts a publish (good) AND no shape break slips through the union uncaught (still-good), the boundary holds. The counter-position's objection is settled only when the DQ presence-check for the `ned_production` `actual` half is built — see follow-up issue.
**Status**: Shipped 2026-08-23 (uncommitted at session end, to land 2026-08-24). All 20 committed feeds verified byte-identical under the merge; live 08-23 payload confirmed to hash to baseline.
**Review by**: 2026-09-07 — **OVERDUE, reviewed 2026-09-10.** The Method's watch window ("the next ~10 scheduled runs") is satisfied for its first half: no publish since 2026-08-24 has been aborted by a sampled-record false positive, and the 09-02 `load_forecast` drift verified byte-identical to baseline the next day. The second half — "no shape break slips through the union uncaught" — remains unmeasurable, because a break that slips through is by construction not observed.

**The counter-position moved, and it moved the way it predicted.** It said the union removes the tripwire's last sight of partial-availability drift "if the DQ gate is itself blind (see the `ned_production` silent-skip gotcha)". On 2026-09-10 `ned_production` was added to `PRESENT_EMPTY_GRACE_FEEDS`, so its TOTAL emptiness is now coerced to absent and non-blocking too. Both of that feed's detectors are now tolerant: the fingerprint unions records, the quality gate graces zero-point runs for up to 3 of them, and `EXPECTED_MIN_POINTS['ned_production'] = 24` cannot see a partial loss across six timestamp maps. The counter-position's precondition — "settled only when the DQ presence-check for the `ned_production` `actual` half is built" — is now **load-bearing rather than a nicety**, and it is still unbuilt (#49).

**Status**: Open, position unchanged, counter-position strengthened. **Review by**: 2026-10-01, or immediately when #49 is built — which is the event that settles it.
**Status 2026-10-06: DORMANT** (maintainer decision). There are no more review dates. It reopens when #49 is built, which is the event that settles it.

### H11 (slot-date, 2026-11-24) — [RESOLVED 2026-12-08 — position holds for correctness; lag not fixed] Slot-date anchoring + an earlier, off-hour cron ends half-size day-ahead publishes (2026-11-24)
**Position**: the 96-point entsoe publishes come from a run collecting the wrong day; anchoring COLLECTION_DATE to the cron slot (now − cron hh:mm) fixes that for any lag < 24h, and moving `0 16` → `23 13` lowers the lag. **Counter**: GitHub lag is unbounded (11-23: 10.7h, growing since Oct); some 96-point days (11-20, 11-22) may have other causes (#74 conflated two).
**Method**: for each scheduled run from 11-24: start lag (`createdAt` − 13:23Z), the `COLLECTION_DATE=` log line, entsoe point count, and any span-shortfall issue on `wind_forecast`/`generation_forecast` (ENTSO-E A69/A71 day-ahead forecasts are due only by 18:00 Brussels — an ON-TIME 13:23Z run can precede them; if so, move the cron to ~`23 16`). Settled-yes: 7 runs, all 192 points, none crossing a wrong date. Settled-no: a 96 with the correct slot date → separate cause; lag > 24h → off-host dispatch (#67) is required, not optional.
**Review by**: 2026-12-01. Augur (session `augur-0a`) is told the outcome.
**Outcome 2026-12-08**: 13 scheduled runs 11-24 → 12-08, all entsoe 192 points, all on the correct slot date, including a 22h29m-late run (12-01 slot ran 12-02 11:52Z, run `46875513072`). Lag was NOT lowered: 2h33m–22h29m. The 12-07 slot published 03:05Z on 12-08, after Augur's 03:00Z gate. Follow-up: three crons + `slot-guard` (`749fb233`), tracked as H12.

### H12 — Three crons per slot + a same-slot guard get each slot published before Augur's 03:00Z gate (2026-12-08)
**Position**: crons at 13:23 / 14:47 / 16:11 UTC fire independently; the first to start publishes and `slot-guard` skips the rest, so publish time = the minimum of three lags. **Counter**: GitHub's lag may be correlated across a repo's crons (a congested queue delays all three), giving the same lag as one cron; and a slot that is short upstream now publishes up to 3x a day, advancing the upstream-empty streak faster.
**Method**: per slot from 12-08: which cron published (the `Scheduled run (slot hh:mm UTC)` line), its lag, the other crons' `slot-guard` notice (skip) or warning (short), entsoe points, publish time vs 03:00Z next day. Settled-yes: 7 slots, all published complete before 03:00Z next day, others skipped. Settled-no: any slot after 03:00Z, or all three crons within ~1h of each other on most days → lag is correlated; then re-enable the off-host timer (#67, `edh-dispatch.timer` on sadalsuud, disabled 2026-12-08).
**Resolved NO, 2026-12-10**: slot 12-09 started 04:17Z and published 04:21Z, after the 03:00Z gate. The lag is correlated: 12-08 crons ran 00:10/01:00/01:48Z, 12-09 04:17/05:17/06:14Z, so three crons buy no more than one. `slot-guard` itself works (all 4 later runs skipped, entsoe 192). The off-host timer remedy is void: Jeroen rejected it for good 2026-12-10 (#67) — EDH runs wholly in GitHub or wholly outside it.

### H10 — Open-Meteo 429 storms are shared-runner-IP contention, not our concurrency (#58)
**Position**: our cap (6) is not the cause; 10-04's storm refused our very first request. **Counter**: storms come with "Too many concurrent requests" and sometimes 5xx; a 6-wide unpaced burst did 429 locally once.
**Method**: `scripts/probe_openmeteo_concurrency.py` via `.github/workflows/openmeteo-probe.yml` plus a local run close in time; both-clean is INCONCLUSIVE. Never dispatch while a collection run is in flight.
**Cost, reviewed 2026-10-28**: after the 10-05 429 budget (`a1a944e`), 22 of 22 scheduled runs from 10-06 to 10-27 published (10-05's own run failed on the unrelated late-cron day roll, fixed `bb39beb`). 9 logged a `rate-limited (retry` line; one real storm (10-13 `38466658651`: 68 rejections, 31 retries) lost 1 of 11 `demand_weather_forecast` locations (`Utrecht_NL`) and still published. Cause unsettled; cost now low. If storms block publishes again, lowering the cap is the next lever.
**Review by**: 2026-11-28. **Trigger fired 2026-11-20** (`44829093119`): every location got 429 `"Daily API request limit exceeded"` — a DAILY QUOTA message, not "too many concurrent". 3 weather feeds empty → critical-feed removal → drift gate blocked the publish. Our ~6-wide burst cannot spend a daily quota at 22:28Z; this favours the shared-IP position. **Decided 2026-12-08 (Jeroen): keyed endpoint.** Built: `forecast_request()` in `collectors/_openmeteo_shared.py` switches to `customer-api.open-meteo.com` when secret `OPENMETEO_API_KEY` is set; inert until Jeroen buys a subscription and adds the secret. Then: settle H10 by the next quota-429 storm not recurring.
**DORMANT 2026-12-10**: waits on the key or another blocked publish.

### H2 review text retired 2026-12-10

**Last run**: 2026-11-18. Last 30 scheduled runs (10-19 → 11-17): 1 failure, drift class (1 of 30 = 3%): `load_forecast` NL lost `forecast_error` for the window (kept `load_actual` in some record; hash-verified 2026-12-08), which is #79, cause known (run `44197847187`). 10-28 → 11-17: 20 of 21 published.
**Review by**: 2026-12-18, same Method; #79 shipped 2026-12-08 (field drift warns), so a #79-shaped day should now publish — count it as published.

### H2 — [RESOLVED 2026-12-11 — position does not hold; the runs it counted ended with the move to sadalsuud, successor H13] Daily-run failures are transient upstream/runner faults, not defects
**Position**: failures are environmental. **Counter**: a failure rate called "transient" is how GoogleWeather 401'd for seven months.
**Method**: tabulate the last 30 scheduled runs by FAILING STEP (*Collect data*, *Assert data quality*, *Schema-drift tripwire*, runner). A non-infrastructure class above ~1 in 10 is a defect: open an issue, do not re-run.
**Standing conclusion**: the position does not hold. Every failure since 08-14 had a distinct, findable cause; the defect is that each all-or-nothing gate's only lever is withholding all 20 feeds. Remedy chosen 2026-09-04: detect, don't relent (#50 alerting, #53 span check). **Do not rebuild a relent** (measured and declined: `memory/archive/project_session_2026_09_04.md`).
**Last run**: 2026-12-10. 29 collecting runs (11-10 → 12-10): 2 failures (7%), both with known causes: `44197847187` (#79, shipped 12-08) and `44829093119` (Open-Meteo quota, H10). Every run since 11-20 published.
**Review by**: 2027-01-10, same Method.

### H17 — [RESOLVED 2026-12-19, position holds] TenneT's 12-13 429 was a burst limit, not the day quota (2026-12-14)
**Position**: 4 calls in 1.3 s; the 4th got a 429 67 ms after the 3rd, with 6 left per the last `X-RateLimit-Remaining-Day` seen. **Counter**: 8 - 3 = 5, so that 6 lags or the quota is not 8; the 429 may be the day quota after all, and the 12-14 retry would only add calls.
**Method**: read `balance_delta_partial.details.rate_limit_headers` (the 429's own headers) and `burst_retries` in the next runs' quality reports; a `complete` status after a burst retry settles it for burst.
**Evidence 2026-12-19**: holds. 12-16, 12-17, 12-18 and 12-19: one 429 right after a fast call, the same window accepted ~30 s later, the day complete. Also measured from the 12-18/19 retries: the quota is 8 a day for balance-delta ALONE (settlement kept returning 200 after it was spent); a refused burst call counts (6 + 1 + 1 = 8 on both days); it resets at 00:00 UTC (spent at 23:30Z, full at 00:30Z; the 429's `Retry-After` points there too).
**Review by**: 2026-12-21.

### H19 — Compressed files break no reader (#9) (2026-12-29) — CONFIRMED 2026-12-31
**Evidence** (slot 12-30, the first compressed one): 21 published files 4.09 MB -> 0.39 MB (10.6x); no mail, quality `info`; augur's 05:00 run normal (6e19c6e); the live dashboard's `energy_price_forecast.json` equals the decrypted slot 12-30 file, so Netlify reads the new form. `market_proxies` changed shape through its rolling date window and an empty gas volume at the source, not through compression.
