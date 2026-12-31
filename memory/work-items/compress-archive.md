# Compress the data, then shrink the history (#9)

**Goal**: about 11 times less growth, and a repo well under 1 GB. Agreed with Jeroen 2026-12-28. The full plan and rehearsals: `git log -p` on this file, before 2027.

## Done

- Readers accept both forms (gzip marker `1f 8b` after decryption): this repo, augur (augur#56), FyE `core`. Writer on since slot 12-30, 10.6 times smaller (H19 confirmed).
- **History rewritten 2026-12-31** on Jeroen's go: `scripts/reencode_history.py`, `.git` 1.2 GB -> 107 MB. Checks: every commit's metadata and every file's decrypted content equal, augur's `commit_times` and training table identical. All commit ids changed: `memory/archive/commit-map-2026-12-31.txt` (old new).
- Fresh clones on situla and sadalsuud (both). Jeroen looked for clones on other machines and found none.

## Next action (2027-01-01)

1. Slot 12-31 published, and augur's 05:00 run of 01-01 normal: the first on the new history.
2. Then delete the set-aside copies (Jeroen: yes, 12-31; pushing from them is disabled): sadalsuud `~/local_dev/edh-collector.pre-rewrite` and `~/local_dev/energydatahub.pre-rewrite`; situla `local/pre-rewrite-2026-12-31/old-dot-git`.
3. **Keep** `local/pre-rewrite-2026-12-31/main-before-rewrite.bundle` for good: the original bytes, main only, restore tested, one copy. Never push it.
4. Close #9, fill in the Outcome, archive this file.

If something is wrong: a clone of the bundle holds the old `main` (d3ffc0d4).

## Still true

- Reruns of augur commits from before augur#56 fail **quietly** on gzipped files (0 rows, exit 0): copy the new `utils/secure_data_handler.py` in. `~/research/augur` on sadalsuud (c474670) has it, uncommitted, and must not be pulled (augur `docs/research-programme-r1.md`, A1).
- GitHub's reported size may lag: old pull requests keep old objects.

## Outcome

(open)
