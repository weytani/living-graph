---
name: living-wiki-curator
description: Ingest sources into an Obsidian LLM wiki safely.
version: 0.1.0
author: David Ryan (weytani), Hermes Agent
license: MIT
platforms: [linux, macos, windows]
metadata:
  hermes:
    tags: [Obsidian, LLM-Wiki, Ingestion, Markdown]
    related_skills: []
---

# Living Wiki Curator

Integrate source material into Karpathy's LLM Wiki using only Markdown, YAML frontmatter, wikilinks, and Dataview. This skill is standalone; no API, script, embedding system, or sibling skill is required.

## When to Use

Use for ingesting a source, extracting relevant entities/concepts, resolving duplicate candidates, and making additive sourced updates. Do not use for deletion, merges, renames, broad repair, or free-form unsourced enrichment.

## Authority and hard stops

Allowed: read; create sourced entity/concept/comparison/query pages; add sourced claims and links to existing agent-owned pages; create a run record.

Forbidden: modify `raw/`; delete; rename or move pages; overwrite non-empty human content; silently resolve contradictions; create a near-duplicate; mark a source processed before verification.

Stop and request review for any destructive action, schema change, ambiguous identity match, contradiction resolution, or batch touching more than ten existing pages. If asked for preview or dry run, stop after the proposed manifest and make no file changes.

## Procedure

1. Orient: read root `SCHEMA.md`, the Living Graph schema supplement, `_meta/living-graph/profile/user-profile.md`, root index/log, and relevant dashboards. Completion: canonical conventions and interests are named.
2. Read the source without modifying it. Create or update a mutable intake sidecar under `_meta/living-graph/intake/`; never store processing state in `raw/`. Extract only source-supported claims and distinguish quotes, paraphrases, and inferences. Completion: every candidate claim has a source locator.
3. Score `lg_relevance` from the profile: 3 primary/active, 2 secondary, 1 adjacent, 0 outside scope. The score controls depth, never truth. Completion: score and matching `lg_interests` are recorded on the intake record.
4. Draft a mutation manifest listing candidate page, base type, `lg_kind`, action, source, fields, confidence, and review need. Completion: no write exists outside the manifest.
5. Resolve before create: search titles, aliases, case-insensitive forms, sources, and meaning. Exact/alias matches resolve; fuzzy matches are candidates requiring review. Completion: every candidate is `existing`, `new`, or `ambiguous`.
6. Apply only approved/additive actions with the correct template. Preserve existing wording; add dated sourced claims and contradictions rather than replacing them. Completion: all writes carry required frontmatter.
7. Interlink in context. Add `related` metadata where it improves Dataview traversal; avoid decorative links. Completion: each new maintained page has at least one meaningful route from an existing page or the index.
8. Re-read every changed file. Check metadata, links, source locators, dates, and duplicate titles. Only then set the mutable intake record's `lg_agent_state` to `processed`; never edit raw to track state. Completion: all checks pass or the run is blocked.
9. Update index, run record, and log with the actual—not proposed—changes. Completion: counts and paths reconcile.

## Frontmatter minimum

Preserve Karpathy-compatible base fields such as `title`, `aliases`, `type`, `created`, `updated`, `tags`, `sources`, `confidence`, `contested`, and `contradictions`. Add `schema: living-graph/v1`, `lg_kind`, `lg_status`, `lg_interests`, `lg_relevance`, typed relationship lists, `lg_review`, `lg_review_reason`, `lg_agent_state`, and `lg_last_agent`. Never redefine the root schema from this role.

## Relevance filters

Prefer entities the owner directly works with, depends on, studies intentionally, or has an active question about. Skip passing celebrities, generic mentions, incidental media references, and concepts that do not clear the local page threshold. Existing entities should be updated only when the source adds new information.

## Pitfalls

- The user profile is an attention lens, not factual evidence.
- Backlinks are automatic, but explicit `related` lists still need meaning.
- A source summary alone is not integration; update existing compiled pages when warranted.
- “Likely true” is not sourced. Leave fields empty rather than fabricate.

## Verification

Confirm raw files are unchanged; all actual mutations appear in the run record; no unapproved destructive action occurred; every new page is discoverable; every substantive claim traces to a source; and Dataview can parse all modified frontmatter.
