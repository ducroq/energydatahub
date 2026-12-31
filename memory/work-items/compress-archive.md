# Compress the data, then shrink the history (#9)

**Goal**: about 11 times less growth, and a repo well under 1 GB. Agreed with Jeroen 2026-12-28; he does not mind rewriting git history.

**Measured 2026-12-28** (20 files of run 261227_183312): 3.0 MB per run in git now; 0.28 MB if gzipped before encryption. Encrypted data does not compress, so the order matters. The archive is in the current tree (7,597 dated files, 1.6 GB), so a history rewrite alone frees little: the old files are re-encoded inside it. Rehearsed 2026-12-31: 106 MB.

## Steps

1-3. **Done 2026-12-29**: readers in this repo, augur (augur#56) and FyE `core` accept both forms (gzip marker `1f 8b` after decryption). FyE has its own copy of the decryption code in `scripts/harvest_buurt_macro.py`, also used by `harvest_energydatahub_macro.py`; the fix is on master. The only FyE clone found (situla) has it; other machines unchecked. `~/research/augur` on sadalsuud (c474670, 12-12) is kept at the commit under test (augur `docs/research-programme-r1.md`, A1), so do not pull it; it got the current `utils/secure_data_handler.py` on 2026-12-30, uncommitted, and reads both forms.
4. **Done 2026-12-31**: writer on since slot 12-30, H19 confirmed (`memory/archive/hypothesis-log-resolved.md`).
5. **Re-encode the dated files**: done inside step 6 by `scripts/reencode_history.py`, no separate commit. **This breaks reruns of augur commits from before augur#56, and quietly** (measured 2026-12-30, c474670): `consolidate` gives 0 rows, exit 0. With only the last slot compressed it loses the last day (144 of 168 rows), exit 0; `decrypt_data_cached.py` with a cache serves the old files and reports 12 of 12 succeeded. `ml/data/asof.py` also only warns. Augur itself now fails loudly (2026-12-30): `consolidate` on an unreadable newest price file, the dashboard build on any unreadable feed. Reruns need the new `utils/secure_data_handler.py` copied in, or a kept plain copy of the archive.
   - Only the encrypted dated feeds. `data/*.json` also matches plain files that `jq` and the drift gate read (`data_quality_report.json`, the `_*` sidecars): leave those.
   - A file that is plain JSON or fails its HMAC: leave it as it is, count it, report it.
   - Timers paused, outside 19:30-05:00.
6. **Rewrite history** (`git filter-repo`, installed on situla), outside 19:30-05:00 with the timers paused. Jeroen's go on the day, after a full mirror backup that has been test-cloned.
   - ⚠️ **augur dates each file by the commit that first added it** (`ml/data/asof.py`, `commit_times`; found 2026-12-30). Dropping the old blobs would date the whole archive to a separate re-encode commit and spoil the as-of tables. So the blobs are re-encoded inside the rewrite, keeping every commit and its date. Check: `commit_times` gives the same answer before and after. It reads the **committer** date (`%cI`) and the file name, so keep both.
   - Augur's nightly gate (`scripts/wait_for_edh.sh`) finds commits by the subject `^Update energy data` and reads `data/data_quality_report.json` from each: keep every subject and that file's version per commit.
   - Never filter by path: that deletes the archive.
   - Keep the mirror backup for good: it holds the only original bytes.
   - Before re-cloning anywhere, look for dated files that were never committed (`git status --ignored`): `data/` is gitignored.

## What the rewrite touches

- Three known clones: situla `~/repos/veen-systems/energydatahub`; sadalsuud `~/local_dev/edh-collector` (resets to origin itself) and `~/local_dev/energydatahub` (augur pulls it: a pull fails or merges the old history back, so re-clone it). Ask Jeroen about clones on other machines.
- The drift gate reads the last 60 commits of the sidecar: keep that history.
- About 66 commit hashes in tracked files, mostly `memory/archive/`, and those in issues, go dead: keep filter-repo's commit map.
- GitHub keeps old objects reachable through old pull requests, so its reported size may lag. Clones do get smaller. The rewrite saves space; it hides nothing.
- Afterwards, never push from a clone made before the rewrite.
- `local/` is not in git: keep it when re-cloning.

## Current status

- Last action (2026-12-29): readers done. Slot 12-28, compressed, read back equal in augur's sadalsuud checkout and in FyE; the dashboard's decrypt script (Python 3.12, local) read all 12 of its feeds. Netlify itself: settled by slot 12-30 (H19).
- Slot 12-28 had the expected values: `gas_flows` 1,700-1,760 GWh on 2 days, `CO2.L` EUR 82.82, `carbon_eua` 125 points, 4 NED series.
- Jeroen, 2026-12-29: nobody else reads the files; writer on for slot **2026-12-30**.
- 2026-12-30: writer switched on (`compress=True` in `save_data_file`, `utils/helpers.py`). All 21 feeds of slot 12-29 written that way read back equal with this repo's and augur's reader, same shape signatures, 10.6 times smaller.
- 2026-12-30, rehearsal on copies, last slot compressed against plain: dashboard decrypt and build, training data, surcharge, LightGBM, profile rule, evaluation, as-of tables and this repo's previous-run reader all give the same result. On sadalsuud, in a scratch copy: Chronos-Bolt, Chronos-2 and Chronos-3 too, same forecasts. A real collection run and Netlify: settled by slot 12-30.
- **2026-12-31, rewrite rehearsed on a scratch copy** (`scripts/reencode_history.py`, usage in its header): bare clone 1.2 GB -> 106 MB, fresh checkout with `.git` 254 MB, 1-2 minutes; every run gives the same hashes. `verify`: 1,624 commits, 9,502 re-encoded blobs, none of ours left ungzipped, 0 errors (message, author, dates, parents, paths, decrypted bytes). `commit_times` equal for all 9,252 files; augur's gate gives the same expectation and verdict; the drift gate reads the rewritten history normally. In the current tree all 7,705 encrypted files are ours, none unreadable. `rewrite` refuses a mirror clone, so it cannot eat the backup; one dependabot commit loses its signature. Not rehearsed: the force push, and the re-clones on sadalsuud.
- **2026-12-31, step 6 DONE** on Jeroen's go. `main` force-pushed d3ffc0d4 -> 60b955ed, `.git` 1.2 GB -> 107 MB. Checks on the final copy: `verify` 0 errors, `commit_times` equal, augur's `ml.data.consolidate` gives an identical table from both archives (10,844 x 10). Fresh clones on sadalsuud (both) and situla; collector, timer, augur's pull and gate run on them.
- **Old commit ids** (before 2026-12-31): look them up in `memory/archive/commit-map-2026-12-31.txt` (old new).
- **Backup**, main only, restore tested: situla `local/pre-rewrite-2026-12-31/main-before-rewrite.bundle` (sha256 beside it). It holds the original bytes; keep it for good, and never push it.
- Set aside, pushing disabled. **Jeroen said yes to deleting all three (2026-12-31), once slot 12-31 and augur's 01-01 run are normal**; keep the bundle: sadalsuud `~/local_dev/{edh-collector,energydatahub}.pre-rewrite`, situla `local/pre-rewrite-2026-12-31/old-dot-git`. Jeroen looked for clones on other machines on 2026-12-31 and found none.
- Next action: check slot 12-31 and augur's 05:00 run of 01-01, the first on the new history. Then close #9 and archive this file.

## Outcome

(open)
