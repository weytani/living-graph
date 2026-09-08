---
title: Living Graph Schema Supplement
type: summary
created: 2026-09-08
updated: 2026-09-08
tags: [system/schema]
schema: living-graph/v1
lg_kind: schema
lg_status: active
---

# Living Graph Schema Supplement

This supplements the root `SCHEMA.md`; it does not replace it. Karpathy's base fields and root-level directory structure remain authoritative. Merge these conventions into the root schema deliberately.

## Ownership

- `raw/`: canonical immutable sources. Agents read but never update processing state there.
- `entities/`, `concepts/`, `comparisons/`, `queries/`: canonical compiled LLM Wiki.
- `epistemics/`: optional compiled concept pages added by Living Graph.
- `_meta/living-graph/`: removable overlay for profile, intake, templates, views, and runs.
- Root `SCHEMA.md`, `index.md`, and `log.md`: canonical; never duplicate inside the overlay.

## Preserve base fields

Use Karpathy-compatible `type`: `entity`, `concept`, `comparison`, `query`, or `summary`. Preserve `title`, `aliases`, `created`, `updated`, `tags`, `sources`, `confidence`, `contested`, and `contradictions` when the local schema uses them.

## Living Graph fields

- `schema`: `living-graph/v1`
- `lg_kind`: controlled refinement
- `lg_status`: controlled workflow state
- `lg_interests`: list of links or stable interest identifiers
- `lg_relevance`: integer 0–3
- `related`, `supports`, `depends_on`, `part_of`, `supersedes`: lists of quoted wikilinks
- `lg_review`: boolean
- `lg_review_reason`: string
- `lg_agent_state`: `unprocessed`, `processed`, or `reviewed`
- `lg_last_agent`: `curator`, `distiller`, `janitor`, `surveyor`, `human`, or `none`

## Controlled values

`lg_kind`: `person`, `organization`, `project`, `tool`, `process`, `event`, `location`, `asset`, `concept`, `source-record`, `assumption`, `decision`, `constraint`, `contradiction`, `synthesis`, `run`, `profile`, `interest`, `schema`, `dashboard`.

`lg_status`: `queued`, `accept`, `skim`, `defer`, `reject`, `seed`, `active`, `review`, `resolved`, `superseded`, `archived`, `running`, `completed`, `partial`, `blocked`, `failed`.

Relationship semantics: `related` is symmetric only when the local schema requires it; `supports`, `depends_on`, `part_of`, `supersedes`, and `contradictions` are directional. Obsidian backlinks provide reverse traversal.

## YAML conventions

Dates are ISO `YYYY-MM-DD`. Empty collections are `[]`. Wikilinks in YAML are quoted. Tags are lowercase and hierarchical. Add a taxonomy entry before a new top-level tag.

Starter tags: `system/*`, `source/*`, `knowledge/*`, `epistemic/*`, and `review/*`.

## Type-specific requirements

- assumption: base `type: concept`; `confidence`, `lg_status`, `sources`
- constraint: base `type: concept`; `scope`, `lg_status`, `sources`
- contradiction: base `type: concept`; `tension`, `lg_status`, `sources`, `contradictions`
- decision: base `type: concept`; `rationale`, `lg_status`, `alternatives`, `sources`
- synthesis: base `type: concept`; `sources`, `related`, `confidence`
- source-record: base `type: summary`; `raw_source`, `lg_status`, `lg_interests`, `lg_relevance`

## Page thresholds and resolution

Create a page when central to one source, present in two sources, or directly relevant at score 3. Do not create passing mentions. Resolve exact names, aliases, case-insensitive forms, and meaning before creation. Fuzzy matches require review and preserve intentional casing.

## Provenance, contradiction, and review

Every substantive compiled page has sources. Multi-source synthesis uses nearby citations/source markers. Never erase an older sourced claim. Destructive actions, classification/schema changes, contradiction resolution, broad retagging, and batches touching more than ten existing pages require explicit human approval.
