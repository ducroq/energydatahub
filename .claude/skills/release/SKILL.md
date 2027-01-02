---
name: release
description: Cut a published-schema version — classify the bump, verify preconditions, write the SCHEMA_CHANGELOG entry, add the migration, sync version references, commit. Stops before the run that publishes it.
disable-model-invocation: true
---

Cut a schema release. Work through the steps in order and **stop at the end of Step 6**: publishing is the engineer's call, never the agent's. Step 7 runs only after the engineer confirms the production run.

Adapted from agent-ready-projects `templates/release.md` (v1.37.0). This repo cuts no git tags and ships no package: the versioned artifact is the **published data schema** (`CURRENT_SCHEMA_VERSION`, `SCHEMA_CHANGELOG` and the migration chain in `utils/schema_registry.py`). Augur reads `metadata.schema_version` off every file and cannot see this code. Once a run publishes files stamped `2.5`, you cannot unsee it. Tag-based template steps do not apply (`memory/project_active_decisions.md`). `disable-model-invocation` stays: the Step 6 stop comes too late to catch an agent that decides on its own to bump.

## Step 0 — Substitute the version placeholder

Commands use a literal `X.Y`. Agree the version in Steps 1-2, then substitute it everywhere. An unsubstituted grep for `X\.Y` finds nothing and reads as "no stale references": if any output shows `X.Y`, start over.

## Step 1 — Establish what changed

The last release is the highest key in `SCHEMA_CHANGELOG`:

```bash
venv/bin/python -c "from utils.schema_registry import CURRENT_SCHEMA_VERSION, SCHEMA_CHANGELOG; print(CURRENT_SCHEMA_VERSION, sorted(SCHEMA_CHANGELOG))"
git log --oneline -G 'CURRENT_SCHEMA_VERSION = ' -- utils/schema_registry.py   # every prior bump
git log <last-bump-commit>..HEAD --oneline
git diff <last-bump-commit>..HEAD --stat
```

Only a change to the **published shape** can need a bump: collectors' `_normalize`/`_parse` output, `utils/data_types.py`, the save logic and metadata stamping in `data_fetcher.py`. Guards (`utils/data_quality.py`, `scripts/detect_schema_drift.py`, workflows) and internals (tests, memory, docs, CI) cannot. If nothing in the first group changed, say so and stop; do not bump "to be safe".

**The shape signature decides, not your reading of the diff.** Collect, then compare (needs `secrets.ini`; a local run spends TenneT's day quota, shared with sadalsuud: ask first):

```bash
venv/bin/python data_fetcher.py
venv/bin/python scripts/detect_schema_drift.py --previous-ref HEAD --warn-only
```

Within-feed shape drift: a bump is required. So is a `[gap]` that **our** change caused (a field removed or dropped on purpose): the gate only warns about it, and what goes missing on the day of the bump is retired from `data/_known_shapes.json`. A source gap that starts that same day is retired too, and its return blocks: check the first bumped run's log. Only catalog drift (feeds added or removed): it is **not**; `schema_version` versions the shape of existing feeds, not which feeds are published.

## Step 2 — Classify the bump

| Bump | When | Examples |
|------|------|----------|
| **MAJOR** (`3.0`) | Augur must change code to keep reading the files | Field removed or renamed; type or units changed; envelope restructured |
| **MINOR** (`2.5`) | New data, additive and optional | New metadata field, nested block, or signal Augur can ignore |
| none | No observable change to a published file | There is no PATCH level |

In order, the first that fires decides: (1) Augur has to do something to keep working: MAJOR, however small the diff. (2) New field or block: MINOR. Otherwise no bump.

Cite the closest precedent in `SCHEMA_CHANGELOG`. `2.4` (additive metadata, migration only stamps the version) is the model MINOR. **Rule 1 outranks precedent**: `2.3` (a rename) and `2.2` (marked breaking) shipped as minors; do not copy them. In any other conflict, follow the precedent and flag it.

**Never pick a version past `X.9`**: `migrate_to_current` compares versions as strings, so `2.10` sorts below `2.2` and hops are skipped silently. After `2.9` comes `3.0`; raise it with the engineer.

Propose the bump **with the reason** and wait for the engineer to confirm. Do not proceed on a guessed version.

## Step 3 — Verify preconditions

Run every check and report real output. **Stop at a failure.** A check you cannot run is reported as "could not verify" and counts as a failure.

```bash
git status --porcelain                            # 1. clean tree
git rev-parse --abbrev-ref HEAD                   # 2. main, unless you have a reason
scripts/run_tests.sh                              # 3. tests pass
venv/bin/python tests/backtest_data_quality.py    # 4. historical files still validate
venv/bin/python -m pytest tests/unit/test_schema_registry.py -v --no-cov   # 5. chain intact
# 6. Version references (put the current version in the first)
git grep -n "2\.4" -- ':!data' ':!docs' ':!memory'
git grep -nE "schema[_ ]version[\"': ]*v?[0-9]+\.[0-9]+" -- ':!data' ':!docs'
git grep -n "CURRENT_SCHEMA_VERSION"
```

- A file at every prior version must still load through the chain to the new one, and check 5 must come to cover the new hop.
- `data/` and `docs/` are excluded on purpose: their files carry the version they were written with. Never rewrite them.
- Judge each hit: a dated memory entry or "the 2.3 rename" is history, not stale. No bulk replace; the second grep never reaches zero.

## Step 4 — Write the SCHEMA_CHANGELOG entry

Add a top-level key with `date` (ISO), `description` (one line) and `changes` (a list). Write for someone deciding whether their parser needs work: "added `balance_delta_status` (complete/synthesised/unknown); absent on historical files, treat as 'unknown'", not "updated metadata". **Say what the migration does NOT do**, as `2.4` does for its missing backfill. `stamp_metadata()` ships this text inside every published file.

## Step 5 — Sync version references

Update only what tracks the current version:

- `utils/schema_registry.py`: `CURRENT_SCHEMA_VERSION`, the changelog entry, and `_migrate_X_to_Y` wired into `MIGRATIONS`. **All three or none.**
- `memory/MEMORY.md` § Current State ("Schema X.Y"); `CLAUDE.md` or `README.md` if they name a version.
- A test that asserts the current version, under the rule below.

What guards the three: the drift script only sees *shape changed without a bump* and says nothing about the chain; `test_schema_registry.py::test_v1_to_current` catches a missing migration; **nothing enforces the changelog entry**.

### The one time you may edit a test

CLAUDE.md's rule stands: tests are not modified to make them pass. **Allowed:** the *expected version literal* (`"2.4"` → `"2.5"`) in a test whose purpose is to assert the current version. **Not allowed:** anything else, such as loosening an assertion, widening a range, deleting a case or skipping a migration test.

The edit hook will fire while the three parts are incomplete; finish them, then re-run check 5. Still red: the chain is wrong. Stop and report, do not touch the test. Then re-run the current-version grep: only hits you mean to leave may remain.

## Step 6 — Commit, then stop

```bash
git add utils/schema_registry.py <each file updated in Step 5>   # never `git add -A`: it can stage a decrypted dump
git status --porcelain          # nothing unexpected staged
git commit -m "Bump published schema to X.Y — <one-line reason>"
```

Leave unrelated changes out. **Then stop and report**: the commit, the version, what changed in the published files, what Augur will see, and the command to publish.

**Do not push, and do not start a collection** (`gh workflow run`, `edh-collect`). The collector on sadalsuud resets to `origin/main` before every run, so a push *is* the release: the next run that publishes (normally 19:30 Dutch time, sooner if the current slot is missing or short) carries the new version, and Augur reads it at 05:00. Approval to cut a release is not approval to publish it.

    # DO NOT RUN — hand this to the engineer
    git push origin main

## Step 7 — After the run is published

Only once the engineer confirms the run:

1. **Verify the version reached disk.** A green run is no proof; check the sidecar and one decrypted published file:

   ```bash
   ssh sadalsuud 'cat ~/.local/state/edh-collector/last_status'
   git pull --ff-only
   venv/bin/python -c "import json;print(json.load(open('data/_shape_signatures.json'))['schema_version'])"
   ```

2. Confirm the drift check passed again on the next *slot's* run, with the date window rolled forward: the first one after a bump can pass for the wrong reason.
3. Update § Current State in `memory/MEMORY.md`. Its version line has no `<!-- verify: -->` probe yet: add one. If it has one by then, rescope it: a *previous version* probe asserts that the version exists in the migration chain. Run a new probe against a known-bad value too.
4. Close the issue it resolves; fill in the Outcome of a work item it completed.

A published version is never reused or rewritten: if it is wrong, cut the next one.
