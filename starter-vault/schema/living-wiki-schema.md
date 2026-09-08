---
title: Living Wiki Schema
type: schema
status: active
created: 2026-09-08
updated: 2026-09-08
tags: [system/schema]
---

# Living Wiki Schema

This file is the local contract for the Living Graph supplement. Adapt it deliberately to the wiki's domain. Existing higher-priority policy wins.

## Layers and ownership

- `raw/`: immutable source truth. Agents may read but never modify, move, or delete.
- `wiki/`: compiled pages maintained by the LLM under role permissions.
- `schema/`, `profile/`: human-governed configuration. Agents may propose changes but do not silently revise them.
- `runs/`, `log.md`: append-oriented operational history.

## Required fields

Maintained wiki pages require:

- `title` string
- `aliases` list
- `type` controlled value
- `status` controlled value
- `created` and `updated` ISO dates
- `tags` list
- `sources` list of quoted wikilinks or source paths
- `related` list of quoted wikilinks
- `confidence` controlled value
- `interest_score` integer 0–3
- `profile_topics` list
- `needs_review` boolean
- `agent_state` controlled value
- `agent_last_action` controlled value

## Controlled values

Types: `source`, `entity`, `concept`, `comparison`, `query`, `assumption`, `decision`, `constraint`, `contradiction`, `synthesis`, `run`, `schema`, `profile`, `dashboard`.

Statuses: `seed`, `active`, `review`, `resolved`, `superseded`, `archived`, `running`, `completed`, `partial`, `blocked`, `failed`.

Confidence: `low`, `medium`, `high`.

Agent state: `unprocessed`, `processed`, `reviewed`.

Agent last action: `curator`, `distiller`, `janitor`, `surveyor`, `human`, `none`.

Relationship types: `related-to`, `supports`, `depends-on`, `part-of`, `supersedes`, `contradicts`.

## YAML conventions

- Dates are unquoted ISO `YYYY-MM-DD`.
- Empty collections are `[]`, never empty strings.
- Wikilinks inside YAML are quoted: `"[[Page Title]]"`.
- Tags are lowercase and hierarchical when useful: `domain/topic`.
- Add a taxonomy below before introducing a new top-level tag.

## Starter tag taxonomy

- `system/*`: schema, profile, dashboard, run
- `source/*`: article, paper, book, transcript, note, media
- `knowledge/*`: entity, concept, comparison, query
- `epistemic/*`: assumption, decision, constraint, contradiction, synthesis
- `review/*`: provenance, contradiction, duplicate, stale, orphan, stub

## Page thresholds

Create a page when a concept/entity is central to one source, appears in at least two sources, or directly advances a profile interest at score 3. Do not create pages for passing mentions. Resolve exact names and aliases before creation. Fuzzy matches require review.

## Provenance and confidence

`sources` is mandatory for substantive content. Multi-source synthesis should place a nearby citation/source marker after material claims, not rely only on page-level frontmatter. `high` confidence requires strong direct or corroborated support; inference normally remains `low` or `medium`.

## Contradictions and supersession

Never erase an older sourced claim. Add the dated newer claim, link both sources, set `needs_review: true` when unresolved, and use `supersedes` only when the evidence clearly supports replacement while preserving history.

## Review gates

Explicit human approval is required before deletion, merge, move, rename, type change, schema/taxonomy change, contradiction resolution, broad retagging, or a batch editing more than ten existing pages.
