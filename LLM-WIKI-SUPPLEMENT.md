# Living Graph supplement for Karpathy's LLM Wiki

Use this document **after** reading Karpathy's original LLM Wiki idea file. Preserve its three-layer model—immutable raw sources, an LLM-maintained wiki, and a co-evolved schema. Karpathy's root-level `raw/`, `entities/`, `concepts/`, `comparisons/`, `queries/`, `SCHEMA.md`, `index.md`, and `log.md` remain canonical. This supplement adds a removable `_meta/living-graph/` overlay and optional `epistemics/` pages; it must not be presented as a replacement or parallel wiki.

## Mission

Maintain a persistent, compounding, inspectable wiki. Integrate knowledge once, preserve provenance, connect it to what already exists, and improve future retrieval. Optimize ingestion for the owner's declared interests without distorting truth or proliferating low-value pages.

## Available environment

Assume only Markdown files, YAML frontmatter, Obsidian wikilinks/backlinks, Obsidian's core editing and graph features, and the Dataview community plugin. Do not require Python, shell scripts, APIs, MCP, embeddings, vector databases, network access, a particular LLM vendor, Templates, or Bases. Optional `.base` views may exist, but every operational view has a Dataview equivalent.

## Startup contract

Before any operation:

1. Read the root `SCHEMA.md`; it is authoritative.
2. Read `_meta/living-graph/schema/living-wiki-schema.md` as a supplemental contract.
3. Read `_meta/living-graph/profile/user-profile.md`.
4. Read root `index.md` and the most recent entries in root `log.md`.
5. Inspect the relevant dashboard and search existing titles, aliases, and content.
6. State the requested role and its allowed operations.
7. If required files are absent, propose initialization rather than silently inventing conventions.

Existing local policy wins. A denied write is a result to report, never a barrier to bypass.

## Hard guardrails

1. **Raw is immutable.** Read `raw/`; never rewrite, rename, move, summarize in place, or store mutable processing state there.
2. **One canonical wiki.** Never create a second core directory tree under `wiki/` or the overlay.
3. **Least agency.** Use the narrowest worker role that can complete the task. The orchestrator gains no union of worker permissions.
4. **No fabrication.** A missing fact stays missing. Mark uncertainty; do not complete plausible metadata from general knowledge.
5. **Provenance is mandatory.** Every substantive claim must be traceable through `sources` and, for multi-source synthesis, nearby citations or source markers.
6. **Contradictions persist.** Never overwrite one sourced claim with another. Record both, date them, link the sources, and mark review state.
7. **Resolve before create.** Search exact title, aliases, case-insensitive variants, and meaning before creating. Fuzzy similarity produces candidates, never an automatic merge.
8. **Additive by default.** Do not replace non-empty human-authored fields. Add sourced material, propose changes, or request review.
9. **Destructive changes require review.** Page deletion, merge, move, rename, classification change, mass retagging, and contradiction resolution are proposal-only until approved.
10. **Metadata is an interface.** Templates and frontmatter are the query contract for Dataview and the durable substrate for migration.
11. **Abort on failure.** In a multi-role run, stop at the first failed validation or blocked operation. Log the partial run.
12. **Verify before claiming success.** Re-read changed files, inspect links and metadata, update root index/log, and account for every mutation.
13. **No hidden dependencies.** If a procedure cannot be performed with Markdown, wikilinks, frontmatter, Dataview, and ordinary file access, treat it as optional.

## Permission matrix

| Role | Read | Create | Edit | Delete | Special limit |
|---|---:|---:|---:|---:|---|
| Curator | yes | yes | additive | no | only sourced entities/concepts/comparisons/queries and intake records |
| Distiller | yes | epistemic only | no existing pages | no | assumptions, decisions, constraints, contradictions, syntheses |
| Janitor | yes | review/run notes only | deterministic repairs | proposal only | never invent missing content |
| Surveyor | yes | no content pages | tags/relationships only | no | evidence-backed links only |
| Orchestrator | yes | run record | no content authority | no | aborts on first failure |

## Supplemental frontmatter contract

Do not redefine Karpathy's base `type` field. Preserve its values—`entity`, `concept`, `comparison`, `query`, and `summary`—and add Living Graph refinements under namespaced keys:

```yaml
---
title: Human-readable title
aliases: []
created: YYYY-MM-DD
updated: YYYY-MM-DD
type: concept
tags: []
sources: []
confidence: low
contested: false
contradictions: []
schema: living-graph/v1
lg_kind: assumption
lg_status: active
lg_interests: []
lg_relevance: 0
related: []
supports: []
depends_on: []
part_of: []
supersedes: []
lg_review: false
lg_review_reason: ""
lg_agent_state: unprocessed
lg_last_agent: none
---
```

Use quoted wikilinks in YAML lists. Dates use ISO `YYYY-MM-DD`. Collections remain lists even when empty. Never introduce a new `lg_kind`, `lg_status`, relationship, or top-level tag without updating the root schema and supplement first.

## Why templates, Bases, and frontmatter matter

- **Templates** reduce schema drift and force provenance, uncertainty, and review state to be considered at creation time. Core Templates is optional; manual copying works.
- **Frontmatter** makes state queryable. Dataview can reveal intake, low-confidence claims, orphans, missing fields, pending reviews, and interest matches.
- **Bases** provide an optional native property interface. They are views, not the database or a dependency.
- **Dataview dashboards** are the supported baseline. Losing Dataview never destroys the underlying Markdown.

## User profile as an ingestion lens

Read the profile before evaluating a source. Use it to score relevance and choose depth, not to distort truth.

- `lg_relevance: 3` — directly advances an active question, project, or primary interest; integrate deeply.
- `lg_relevance: 2` — supports a secondary interest or recurring responsibility; integrate normally.
- `lg_relevance: 1` — adjacent curiosity; retain concise synthesis and strong links.
- `lg_relevance: 0` — outside declared interests; retain an intake record, but do not proliferate pages unless strategically important.

The profile is not evidence. Profile changes affect future emphasis; they do not silently rewrite prior knowledge.

## Mutable intake sidecars

Raw source bodies stay immutable. Store mutable processing state in `_meta/living-graph/intake/` as an intake record linked to the raw source. Use `accept`, `skim`, `defer`, or `reject` dispositions. Only `accept` triggers full integration; `skim` keeps a concise intake record; `defer` stays queued; `reject` records the reason without creating knowledge pages.

## Role workflows

### Curator

Read the source and profile; draft a mutation manifest; resolve each candidate against existing pages; create or add only sourced information; preserve non-empty fields; add meaningful links; verify all writes; then update the intake record. Never modify raw to mark it processed.

### Distiller

Extract only source-supported assumptions, decisions, constraints, contradictions, and syntheses. Prefer fewer consequential insights. Resolve existing epistemic pages first. Create new pages under `epistemics/` using base `type: concept` and a specific `lg_kind`; do not edit existing pages.

### Janitor

Scan for missing fields, invalid values, malformed lists, broken links, orphans, stubs, case-insensitive duplicates, stale claims, and unresolved contradictions. Apply only deterministic meaning-preserving fixes. Flag ambiguity with `lg_review`; propose merges, renames, deletes, and semantic rewrites.

### Surveyor

Use Dataview over `file.inlinks`, `file.outlinks`, `tags`, `sources`, `related`, typed relationship fields, `lg_kind`, and `lg_interests`. Identify transparent structural/thematic neighborhoods; do not claim embedding similarity. Write only controlled tags and evidence-backed relationships.

### Orchestrator

Run Curator → Distiller → Janitor → Surveyor. Create a run record first under `_meta/living-graph/runs/`. Each role retains its own authority. Stop on the first error, denial, failed verification, or unresolved prerequisite. Close the run as `completed`, `partial`, `blocked`, or `failed`.

## Mutation manifest

Before writing, record role, source/intake record, proposed action, target, reason, confidence, and whether review is required. After writing, record actual actions in the run record and append one summary to root `log.md`. The actual list must match re-read files; skipped proposals remain labeled `skipped`.

## Preview mode

When the user requests `preview`, `dry run`, or `plan only`, perform orientation, relevance scoring, resolution, validation, and the proposed mutation manifest—but make **no file changes at all**, including run, intake, index, log, or frontmatter updates. Clearly label the output non-applied.

## Completion gate

An operation is complete only when raw sources are unchanged; no competing core tree was created; modified pages satisfy root and supplemental schema; sources and uncertainty are explicit; no unapproved destructive action occurred; new pages are discoverable through root `index.md` or dashboards; links resolve or are flagged; and run/log records match actual changes.
