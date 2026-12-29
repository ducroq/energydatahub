# Compress the data, then shrink the history (#9)

**Goal**: about 11 times less growth, and a repo well under 1 GB. Agreed with Jeroen 2026-12-28; he does not mind rewriting git history.

**Measured 2026-12-28** (20 files of run 261227_183312): 3.0 MB per run in git now; 0.28 MB if gzipped before encryption. Encrypted data does not compress, so the order matters. The archive is in the current tree (7,597 dated files, 1.6 GB), so a history rewrite alone frees little: the old files must be re-encoded first. Expected afterwards: 0.1-0.2 GB, extrapolated from that one run.

## Steps

1. **Wait** for one or two good evening slots with the 12-28 changes.
2. **Readers first**, here and in augur: after decryption, unzip when the data starts with the gzip marker (`1f 8b`), else read as before. Here: `utils/secure_data_handler.py`. In augur its own copy, `utils/secure_data_handler.py`, used by `decrypt_data_cached.py` (Netlify build) and `ml/data/consolidate.py` (nightly job). Agree it with the augur session or an augur issue. **Third reader, found 2026-12-29**: FyE `core`, `scripts/harvest_buurt_macro.py` (`_decrypt_and_verify`, also used by `harvest_energydatahub_macro.py`), has its own copy and fails on a compressed file. It needs the same two lines **before step 4**, in every clone that runs it.
3. **Check augur live**: its sadalsuud checkout and the dashboard build both read a compressed sample.
4. **Writer on** here. Shape signatures are computed on the data, not the file: confirm no drift. Follow one slot through to augur's forecast.
5. **Re-encode the dated files** in one commit; read every file back and compare the decrypted content with the original before replacing it.
6. **Rewrite history** (`git filter-repo`, installed on situla), outside 19:30-05:00 with the timers paused. Jeroen's go on the day, after a full mirror backup that has been test-cloned.

## What the rewrite touches

- Three known clones: situla `~/repos/veen-systems/energydatahub`; sadalsuud `~/local_dev/edh-collector` (resets to origin itself) and `~/local_dev/energydatahub` (augur pulls it: a pull fails or merges the old history back, so re-clone it). Ask Jeroen about clones on other machines.
- The drift gate reads the last 60 commits of the sidecar: keep that history.
- About 8 commit hashes in the docs, and those in issues, go dead: keep filter-repo's commit map.
- GitHub keeps old objects reachable through old pull requests, so its reported size may lag. Clones do get smaller. The rewrite saves space; it hides nothing.
- Afterwards, never push from a clone made before the rewrite.
- `local/` is not in git: keep it when re-cloning.

## Current status

- Last action (2026-12-29): steps 1-3 done. Readers live here, in augur (augur#56, merged) and in FyE `core` (pushed to master). Slot 12-28, compressed, read back equal in augur's sadalsuud checkout and in the FyE reader; the dashboard's decrypt script (Python 3.12, local) read all 12 of its feeds. Netlify itself has not yet read a compressed file.
- Jeroen, 2026-12-29: nobody else reads the files; writer on for slot **2026-12-30**.
- Next action: on 12-30, once slot 12-29 has published and augur's 05:00 job was normal, pass `compress=True` in `save_data_file` (`utils/helpers.py`) and push before 19:30. After the slot: files about 11 times smaller, no drift, and next morning augur's forecast and the dashboard. Undo: that one line.

## Outcome

(open)
