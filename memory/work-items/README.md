# Work items

Savepoints for work in flight that spans more than two sessions: one `short-slug.md` per item, from the
agent-ready-projects `work-item.md` template (**What & Why**, **Current Status**, **Decisions**,
**Open Questions**, **Outcome**).

- Create one at the *start*, with a pointer in `memory/MEMORY.md` under **"In flight"**:
  `- [Short description] → memory/work-items/slug.md [in progress]`
- When it lands or is abandoned: fill in **Outcome**, promote what must last (ADR, `memory/gotcha-log.md`, a topic
  file, `CLAUDE.md`), then **delete the file** and its pointer.
- They live here, not under `docs/`: that is the public publish root, and a work item describes what is *not yet fixed*.
