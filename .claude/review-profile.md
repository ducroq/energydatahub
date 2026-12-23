# Review profile — energydatahub

Read by `review-changes` Step 1: this repo's half of that skill. History of every rule here: `git log -p` on this file.

## Risk tiers

| Tier | File patterns |
|------|-------------|
| **HIGH** | `collectors/**`, `utils/**`, `/data_fetcher.py`, `scripts/**`, `.github/workflows/**`, `.claude/**`, `.gitignore`, `settings.ini`, `data/_shape_signatures.json`, `data/_upstream_empty_streak.json`, `data/_issue_streak.json`, `tests/**`, `pytest.ini`, `requirements.txt`, `requirements.lock` |
| **MEDIUM** | `CLAUDE.md`, `docs/**`, `/README.md`, `.github/dependabot.yml`, `memory/project_published_dataset_checklist.md` |
| **LOW** | `memory/**`, `memory/work-items/**`, `data/**` |

No Depth column: the skill gates each lens on the tier (guarantee-preservation HIGH only;
doc-accuracy MEDIUM and HIGH; shell-correctness HIGH with shell changed; adversarial always), plus
this file's project lenses. At HIGH that is four lenses, five when shell or YAML changed.
Full depth regardless of tier: a diff over 200 lines; any diff that removes or loosens a check (a
deleted guard, a weakened assertion, a broadened exclusion, an added gate exemption); any change to
a shell script or executable, a predicate on the FILE (mode, shebang), not on `scripts/**`.
Trimming tiers cannot make these cheaper; only splitting the change can.
`**` crosses directory levels; a leading `/` anchors to the repo root. Most specific pattern wins;
on a tie, the highest tier.

## Guarantee surfaces

⚠️ **Every path here must sit in the HIGH row above.** The guarantee lens is HIGH-gated, so a
guarantee on a lower-tiered path can never fire — and the report renders that as a clean pass.
Check it in this direction: read each entry, then find its tier above.

- utils/schema_registry.py: any shape change bumps CURRENT_SCHEMA_VERSION *and* adds a
  _migrate_X_to_Y function *and* adds a SCHEMA_CHANGELOG entry. All three or none.
  Migrations are backward-compatible: an old file must still load.
- utils/data_types.py: the {metadata, data} envelope. EnhancedDataSet/CombinedDataSet
  shape is the published contract.
- utils/data_quality.py: DATASET_MISSING_SEVERITY is the SINGLE registry for missing-feed
  severity — no parallel list may reappear. Only 'critical' aborts a publish.
- utils/secure_data_handler.py: AES-CBC + HMAC-SHA256 on everything published; keys never
  inlined, never logged.
- settings.ini: `encryption = 1`. This is the switch that decides whether the published
  files are ciphertext or plaintext. Any diff that clears, comments out, or conditionalises
  it publishes the whole dataset in the clear in a public repo's `docs/`. Treat a change
  here as GUARANTEE WEAKENED unless the diff also explains why publishing plaintext is
  intended.
- data/_shape_signatures.json: the schema-drift tripwire's baseline — it must stay tracked,
  or `git show HEAD:` in scripts/detect_schema_drift.py resolves to nothing and the tripwire
  silently passes. Same for data/_upstream_empty_streak.json and the #38 escalation counter.
- collectors/base.py: retry + circuit breaker + validation contract. NonRetryableError
  bails without retry; UpstreamNoDataError fast-fails without tripping the breaker.
  collect() resets quality issues and auto-injects metadata['collector_quality_issues'].
  A collector overriding collect() must preserve that whole chain.
- data_fetcher.py: every published feed sits in every publish list, `quality_datasets` and
  `EXPECTED_DATA_TYPE`. Adding a feed to some
  lists but not all silently breaks publishing — a real BLOCKER on c40a53b. Enforced by
  tests/unit/test_published_feed_registries.py; the wiring it cannot see is in
  memory/project_published_dataset_checklist.md.
- .github/workflows/collect-data.yml: completeness tripwire, schema-drift tripwire, quality
  gate all still run and still fail loudly. Actions stay SHA-pinned.
- scripts/detect_schema_drift.py: within-feed drift fails; catalog drift warns; removed
  CRITICAL_FEEDS escalate; a diff consisting ONLY of `metadata.collector_quality_issues`
  is excused entirely (2026-09-21); volatile and member drift warn but never on
  CRITICAL_FEEDS; field drift warns, and on a critical feed only for the fields
  FIELD_DRIFT_CRITICAL_EXCEPTIONS names (#79, 2026-12-08), filing a `field-drift` issue.
  Volatile membership stays derived from history, not hand-listed.
- scripts/run_collection.sh (the daily run on sadalsuud): syncs to origin/main first; a collector
  exit, missing report, quality `critical` or drift block stops it before publish via `die`, and a
  warning never does (a short ENTSO-E slot after 04:00 publishes, then fails); a failed run is
  mailed by the unit's `OnFailure=` alert, notes and persistent issues by the script; its log holds
  API keys and stays outside the repo.
- All timestamps normalized to Europe/Amsterdam.

## Test baseline

`venv/bin/python -m pytest tests/ -x -m "not manual"` (1142 passing at 2026-12-23); one file:
`venv/bin/python -m pytest tests/unit/test_x.py -v`. Use `venv/bin/python`, never the system
interpreter. Only the full suite's exit code counts: a single-file run fails the 20% coverage floor
by design. No lint step.

## Always-full-depth carve-outs (project additions)

None beyond the skill's own list.

## Project lenses

- `shell-and-yaml-correctness` — HIGH only, and only when the diff contains shell or YAML: a changed
  `*.sh`, `.github/workflows/**`, or an executable with a shell shebang (a predicate, not `scripts/**`).

```
You are reviewing shell and GitHub Actions changes for correctness.

Shell:
1. set -u safe? No unbound variables on the changed paths.
2. Quoting correct? No word-splitting bugs, spaces in filenames handled.
3. Edge cases: empty input, missing files, unexpected exit codes.
4. Non-determinism introduced (date, random, network)?
5. Are error exits explicit and loud, not silent? A `|| true` added to quiet a failure is
   the single most common way this repo's tripwires stop tripping.

GitHub Actions:
6. Are all actions still SHA-pinned (not @v4 / @main)?
7. Does a step that must fail the run use `if: success()` rather than `if: always()`?
8. Does any step swallow a non-zero exit (pipes, `continue-on-error`, trailing `|| echo`)?
9. Are secrets referenced via ${{ secrets.* }} only, never echoed or written to a file
   that gets committed or published to docs/?

Report: OK or ISSUE, with the specific bug.
```

- `end-to-end-trace` — HIGH only, and only when the diff adds or changes a field, check, severity or
  quality signal.

```
This project has a documented three-incident failure pattern: a registered behaviour that
is expected to enforce or surface something silently no-ops at a downstream layer, and the
absence looks identical to "data is clean". Instances: GoogleWeather returned success exit
codes for 7 months while 401-ing; validate_value_ranges silently no-op'd on 2-level-nested
feeds for ~3 months; TenneT's collect() override bypassed BaseCollector's metadata
auto-inject so balance_delta_status populated in memory but never reached the published file.
Signature: unit tests green, live run silently drops the new field.

For every new or changed field, check, severity, or quality signal in this diff, trace it
through EVERY layer until it is observable on disk or in the operator log:

  reset -> fetch -> parse -> normalize -> validate -> metadata -> inject -> dataset
  -> data_fetcher save -> shape signature -> encryption -> docs/ publish -> quality report

Name the layer at which you lose sight of it, and say what would have to be observed —
a file under data/, a key in _shape_signatures.json, a line in the quality report — to
prove it survives. "The unit test asserts it" is not proof; that is exactly what was
green in all three incidents.

Second check, the parallel-registry rule: does this diff add an entry to a hand-maintained
list keyed on a feed/dataset identifier? If so, find every OTHER list keyed on the same
identifier and confirm the entry was added to all of them. Two incidents: data_quality.py
had 3 parallel severity lists; collect-data.yml had 2 parallel publishable-feed lists and
nordic_hydro was added to one but not the other.

Report: TRACED (naming the observable) or LOST AT <layer>, plus REGISTRIES CONSISTENT or
the list that is missing the entry.
```


## Project additions to the shipped lens prompts

None.

## Project procedure kept with the profile

None.

## Outside reader

For a reader outside Claude, run `outside-run review --repo energydatahub --tier LOW|MEDIUM|HIGH --diff A..B`. It picks the
engine for the tier, holds back what may not be sent, and lists what a fresh Claude reader still has to do (exit 7). The rules
and the engine table are in infra's `ai-tooling/stack.md` §5, "Who reviews a change". A direct `codex`, `vibe` or `copilot`
call is refused by a hook. (Added from the infra session with the engineer's ok, 2026-12-16.)
