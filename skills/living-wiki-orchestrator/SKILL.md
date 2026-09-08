---
name: living-wiki-orchestrator
description: Coordinate guarded LLM wiki maintenance roles.
version: 0.1.0
author: David Ryan (weytani), Hermes Agent
license: MIT
platforms: [linux, macos, windows]
metadata:
  hermes:
    tags: [Obsidian, LLM-Wiki, Governance, Orchestration]
    related_skills: []
---

# Living Wiki Orchestrator

Coordinate a maintenance run without accumulating the permissions of the roles being coordinated. This standalone prompt contains enough policy to run the sequence even when no sibling skill loader exists.

## When to Use

Use for a full ingest/maintenance pass, catch-up across several sources, or a controlled sequence of curator, distiller, janitor, and surveyor work. For one narrow task, use only that role's authority.

## Global guardrails

Raw sources are immutable. No fabrication. Resolve before create. Preserve provenance and contradictions. Human-authored non-empty fields are additive-only. Delete, merge, move, rename, type/namespace changes, contradiction resolution, and broad retagging require explicit review. Metadata must follow the local schema. No role may exceed its own permission even when this orchestrator requests it.

## Embedded role matrix

- Curator: create sourced knowledge pages and make additive sourced edits; no delete.
- Distiller: create epistemic pages only; no edits or deletes.
- Janitor: deterministic repair of existing pages; destructive/semantic changes are proposals.
- Surveyor: tags and relationships only; no content creation, prose edits, or deletion.
- Orchestrator: create/update only the run record and log; no independent content authority.

## Preview mode

If asked for preview, dry-run, or plan-only operation, perform orientation and produce the complete proposed manifest without creating the run record or changing any file. Mark every item non-applied. Otherwise continue with the procedure below.

## Procedure

1. Orient by reading root `SCHEMA.md`, the Living Graph schema supplement/profile, root index/log, and dashboards. Completion: prerequisites and requested scope are explicit.
2. Create a run record under `_meta/living-graph/runs/` from the overlay template with `lg_status: running`, target sources, requested roles, and an empty manifest. Completion: run path exists before content mutation.
3. Build the proposed mutation manifest. Mark destructive, ambiguous, schema-changing, or >10-existing-page batches for review. Completion: scope is bounded.
4. Run sequentially: Curator → Distiller → Janitor → Surveyor. A skipped role is logged as skipped, not silently omitted. Completion: each started role has a status and counts.
5. After each role, verify its changes against its authority and the schema. If verification fails or policy denies an action, stop immediately. Do not run dependent later roles. Completion: the run is either safe to continue or closed partial/blocked/failed.
6. On success, reconcile proposed versus actual mutations, update index once, append one log entry, and close the run as completed. Completion: every changed path and count matches the re-read files.

## Failure handling

- `blocked`: policy or review prevents the next action; no unsafe action attempted.
- `failed`: execution or verification error; later roles did not run.
- `partial`: earlier roles completed but the run intentionally stopped.
- `completed`: all requested roles and completion checks passed.

Record the failed role, last verified action, untouched remaining scope, and exact user decision needed. Never continue “best effort” after a failure that may invalidate downstream assumptions.

## Profile-aware ingestion

The profile controls emphasis at ingestion: score 3 for primary/active, 2 for secondary/standing, 1 for adjacent curiosity, 0 outside scope. It does not authorize omission of source metadata, change truth, or support claims.

## Pitfalls

- Coordination is not permission escalation.
- Parallel role execution can race on the same metadata; the canonical run is sequential.
- Logging an intended change is not proof it happened; reconcile by re-reading.
- Dataview query output is a view of metadata, not an independent source of truth.

## Verification

Confirm raw files are unchanged; every content mutation maps to the role active at that moment; no later role ran after failure; all frontmatter parses; links and index entries resolve; and run/log state matches actual changes.
