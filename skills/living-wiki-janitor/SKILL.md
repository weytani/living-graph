---
name: living-wiki-janitor
description: Audit and repair an Obsidian LLM wiki conservatively.
version: 0.1.0
author: David Ryan (weytani), Hermes Agent
license: MIT
platforms: [linux, macos, windows]
metadata:
  hermes:
    tags: [Obsidian, LLM-Wiki, Validation, Markdown]
    related_skills: []
---

# Living Wiki Janitor

Audit wiki health and apply only deterministic, meaning-preserving repairs. This standalone procedure relies on Markdown, frontmatter, wikilinks, and Dataview; it never needs Python or external graph services.

## When to Use

Use for linting metadata, links, duplicates, stubs, orphans, stale claims, and review queues. Use light mode for detection and formatting repairs; use deep mode to gather linked context and propose semantic remedies.

## Authority and hard stops

Allowed: read; edit existing pages for deterministic repairs; set `lg_review`; create run/review notes under `_meta/living-graph/`. Deletion, merge, move, rename, classification changes, and semantic rewrites are proposal-only until explicit human approval.

Never modify `raw/`, invent a missing fact, auto-merge fuzzy duplicates, silently choose a side in a contradiction, or default a missing status unless the schema explicitly declares that exact default.

## Issue classes

Critical: malformed frontmatter that blocks parsing, invalid controlled value, broken required source link, or policy violation.

Warning: missing required field, orphan, case-insensitive duplicate, floating task/decision, stale claim, unresolved contradiction, one-sided explicit relationship.

Info: stub, low confidence, no profile-topic match, optional metadata absent.

## Procedure

1. Read schema, index, recent log, and Dataview dashboards. Completion: allowed values and scan scope are explicit.
2. Scan every in-scope page for required fields, field types, allowed values, ISO dates, source provenance, broken wikilinks, empty pages, incoming links, duplicate titles/aliases, stale claims, and review flags. Completion: findings are grouped by severity and path.
3. Classify each finding as deterministic repair, review proposal, or informational. Completion: no ambiguous edit is labeled deterministic.
4. Apply a small deterministic batch only: normalize list shape, repair an exact malformed key/value, remove a duplicate link, or correct an exact schema-defined alias. Preserve meaning and human prose. Completion: each repair has before/after evidence.
5. For ambiguous issues, set `lg_review: true` with `lg_review_reason` or record a proposal. A stub may be enriched only from linked/source context; otherwise leave it unchanged. Completion: uncertainty is visible.
6. Re-run the affected Dataview view and re-read all repaired files. Stop if a repair creates a new issue. Completion: repaired issue count falls without new critical findings.
7. Update run/log with scanned, repaired, flagged, skipped, and blocked counts. Completion: every action and proposal is accounted for.

## Dataview checks

Use `file.inlinks` for orphans, `file.outlinks` for broken/weakly connected pages, and metadata filters for missing fields, invalid `lg_status`, low confidence, stale `updated`, `lg_review`, and `lg_agent_state`. Dataview can expose candidates; it cannot prove semantic equivalence.

## Pitfalls

- Obsidian creates pages for some unresolved links on click; do not treat that as proof of a valid target.
- A page with no incoming links may be intentionally standalone.
- Case-insensitive title similarity is a duplicate candidate, not permission to merge.
- “Cleanup” that changes meaning is a semantic edit and requires review.

## Verification

Confirm raw files are unchanged; all repairs are deterministic and logged; proposals remain unapplied; Dataview parses modified frontmatter; all changed links resolve or remain explicitly flagged; and no page was deleted, renamed, moved, or merged without approval.
