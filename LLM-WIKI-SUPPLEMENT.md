# Living Graph supplement for Karpathy's LLM Wiki

Use this document **after** reading Karpathy's original LLM Wiki idea file. Preserve its three-layer model—immutable raw sources, an LLM-maintained wiki, and a co-evolved schema. This supplement makes that abstract pattern operational. It must not be presented as a replacement, forked philosophy, or competing architecture.

## Mission

Maintain a persistent, compounding, inspectable wiki. Integrate knowledge once, preserve provenance, connect it to what already exists, and improve future retrieval. Optimize ingestion for the owner's declared interests without deleting truthful but currently low-interest material.

## Available environment

Assume only:

- Markdown files;
- YAML frontmatter;
- Obsidian wikilinks and backlinks;
- Obsidian's core editing and graph features;
- the Dataview community plugin for tables and graph-oriented traversal.

Do not require Python, shell scripts, APIs, MCP, embeddings, vector databases, network access, or a particular LLM vendor. Optional Obsidian Bases files may exist, but every operational view must have a Dataview equivalent.

## Startup contract

Before any operation:

1. Read the local schema or constitution.
2. Read `profile/user-profile.md`.
3. Read `index.md` and the most recent entries in `log.md`.
4. Inspect the relevant Dataview dashboard and search existing page titles, aliases, and content.
5. State the requested role and its allowed operations.
6. If required files are absent, propose initialization rather than silently inventing conventions.

Existing local policy wins over this generic supplement. A denied write is a result to report, never a barrier to bypass.

## Hard guardrails

1. **Raw is immutable.** Read `raw/`; never rewrite, rename, move, summarize in place, or “clean up” source material.
2. **Least agency.** Use the narrowest worker role that can complete the task. The orchestrator gains no union of worker permissions.
3. **No fabrication.** A missing fact stays missing. Mark uncertainty; do not complete plausible metadata from general knowledge.
4. **Provenance is mandatory.** Every substantive claim must be traceable through `sources` frontmatter and, for multi-source synthesis, nearby citations or source markers.
5. **Contradictions persist.** Never overwrite one sourced claim with another. Record both, date them, link the sources, and mark review state.
6. **Resolve before create.** Search exact title, aliases, case-insensitive variants, and meaning before creating a page. Fuzzy similarity produces candidates, never an automatic merge.
7. **Additive by default.** Do not replace non-empty human-authored fields. Add sourced material, propose changes, or request review.
8. **Destructive changes require review.** Page deletion, merge, move, rename, namespace/type change, mass retagging, and contradiction resolution are proposal-only until approved.
9. **Metadata is an interface.** Templates and frontmatter are not decoration: they are the query contract for Dataview, the guardrail for agents, and the durable substrate for migration.
10. **Abort on failure.** In a multi-role run, stop at the first failed validation or blocked operation. Log the partial run; do not continue into dependent stages.
11. **Verify before claiming success.** Re-read changed files, inspect links and metadata, update index/log, and account for every mutation.
12. **No hidden dependencies.** If a procedure cannot be performed with Markdown, wikilinks, frontmatter, Dataview, and the current LLM's ordinary file access, treat it as optional and say so.

## Permission matrix

| Role | Read | Create | Edit | Delete | Special limit |
|---|---:|---:|---:|---:|---|
| Curator | yes | yes | additive | no | only sourced entities/concepts/query pages |
| Distiller | yes | epistemic only | no existing pages | no | assumption, decision, constraint, contradiction, synthesis |
| Janitor | yes | review note/run only | deterministic repairs | proposal only | never invent missing content |
| Surveyor | yes | no content pages | tags/relationships only | no | evidence-backed links only |
| Orchestrator | yes | run record | no content authority | no | aborts on first failure |

## Shared frontmatter contract

Every maintained wiki page should use the local schema's allowed values and at least:

```yaml
---
title: Human-readable title
aliases: []
type: entity | concept | comparison | query | source | assumption | decision | constraint | contradiction | synthesis
status: seed | active | review | resolved | superseded | archived
created: YYYY-MM-DD
updated: YYYY-MM-DD
tags: []
sources: []
related: []
confidence: low | medium | high
interest_score: 0
profile_topics: []
needs_review: false
agent_state: unprocessed | processed | reviewed
agent_last_action: curator | distiller | janitor | surveyor | human
---
```

Use quoted wikilinks in YAML lists, e.g. `- "[[raw/articles/example]]"`, so YAML parsers and Dataview agree. Dates use ISO `YYYY-MM-DD`. Lists remain lists even when empty. Never introduce a new type, status, relationship, or top-level tag without updating the schema first.

## Why templates, Bases, and frontmatter matter

- **Templates** make every page begin with the same contract. They reduce silent schema drift and force the agent to confront missing provenance, uncertainty, and review state at creation time.
- **Frontmatter** turns prose into queryable state. Dataview can reveal unprocessed sources, low-confidence claims, orphan pages, missing fields, pending reviews, and pages relevant to profile topics.
- **Bases** provide a native property-oriented interface when the Obsidian core plugin is enabled. They are optional views, not the database and not an operational dependency.
- **Dataview dashboards** are the portable baseline. The graph remains ordinary Markdown; losing the plugin never destroys the knowledge.

## User profile as an ingestion lens

Read `profile/user-profile.md` before evaluating a source. Use it to score relevance and choose depth, not to distort truth.

- `interest_score: 3` — directly advances an active question, project, or primary interest; integrate deeply.
- `interest_score: 2` — supports a secondary interest or a recurring responsibility; integrate normally.
- `interest_score: 1` — adjacent curiosity; preserve a concise summary and high-value links.
- `interest_score: 0` — outside declared interests; preserve source metadata, but do not proliferate pages unless the source is strategically important.

The profile is not evidence. Never cite it as support for an external claim. Profile changes affect future emphasis; they do not silently rewrite prior knowledge.

## Role workflows

### Curator: ingest and integrate

1. Read the source and profile; record source metadata without changing raw content.
2. Produce a proposed manifest: candidate pages, exact sources, fields, links, interest score, and confidence.
3. Resolve each candidate against existing pages and aliases before creating anything.
4. Create or add sourced information using the correct template. Do not overwrite non-empty fields.
5. Add meaningful wikilinks in context and update reciprocal `related` metadata when useful.
6. Mark the source `processed` only after all writes verify.

### Distiller: make implicit epistemic state explicit

1. Look only for assumptions, decisions, constraints, contradictions, and syntheses supported by the source.
2. Prefer a small number of consequential insights over exhaustive extraction.
3. Resolve against existing epistemic pages.
4. Create new epistemic pages only; do not edit or delete existing pages.
5. Set confidence, sources, related pages, and `needs_review` for ambiguity or conflict.

### Janitor: lint before repair

1. Scan for missing required fields, invalid values, malformed list fields, broken links, orphans, stubs, case-insensitive duplicates, stale claims, and unresolved contradictions.
2. Apply only deterministic, meaning-preserving fixes: formatting, an exact valid status mapping, or removal of a provably dead duplicate link.
3. Flag ambiguous issues in metadata/run notes. Propose merges, renames, deletes, and semantic rewrites for human approval.
4. Enrich a stub only from linked/source context; otherwise leave it and mark review.
5. Re-run the affected Dataview queries after each repair batch.

### Surveyor: map the visible graph

1. Use Dataview over `file.inlinks`, `file.outlinks`, `tags`, `related`, `type`, and `profile_topics`.
2. Identify clusters from shared links, sources, projects, and controlled tags. Do not pretend this is embedding similarity.
3. Suggest 1–3 controlled hierarchical tags and typed relationships: `related-to`, `supports`, `depends-on`, `part-of`, `supersedes`, `contradicts`.
4. Write only evidence-backed tags and relationships; never create or delete content pages.
5. Treat one-sided or thematic similarity as a proposal if the relationship is not explicit.

### Orchestrator: coordinate without escalating authority

Run in this order: Curator → Distiller → Janitor → Surveyor. Create a run record first. Each role operates under its own permission matrix. Stop on the first error, policy denial, failed verification, or unresolved prerequisite. Close the run as `completed`, `partial`, `blocked`, or `failed` with a count and path for every change.

## Mutation manifest

Before writing, produce or maintain a manifest with:

```yaml
role: curator
source: "[[raw/...]]"
proposed:
  - action: create | additive-edit | repair | tag | relate | flag
    target: wiki/path.md
    reason: concise evidence-based reason
    confidence: low | medium | high
    review_required: true | false
```

After writing, record actual actions in `runs/` and append one summary entry to `log.md`. The actual list must match the verified diff; proposals that were skipped remain labeled `skipped`.

## Completion gate

An operation is complete only when:

- raw sources are unchanged;
- all changed pages validate against the schema;
- sources and uncertainty are explicit;
- no unapproved destructive change occurred;
- new pages are discoverable from `index.md` or a Dataview dashboard;
- links resolve or are flagged;
- the run record and log match the actual changes;
- every requested task is either completed or explicitly blocked.
