---
name: living-wiki-surveyor
description: Map wiki neighborhoods with Dataview and wikilinks.
version: 0.1.0
author: David Ryan (weytani), Hermes Agent
license: MIT
platforms: [linux, macos, windows]
metadata:
  hermes:
    tags: [Obsidian, LLM-Wiki, Dataview, Graph]
    related_skills: []
---

# Living Wiki Surveyor

Map structural and thematic neighborhoods using only explicit metadata, wikilinks, backlinks, and Dataview. This is not semantic embedding or vector clustering, and it must never be described as such.

## When to Use

Use to discover hubs, orphans, recurring source neighborhoods, shared profile topics, and evidence-backed relationship candidates. Do not use to create content pages, repair prose, or adjudicate contradictions.

## Authority and hard stops

Allowed: read; add controlled tags; add evidence-backed `related` or typed relationship metadata; create a run record.

Forbidden: modify `raw/`; create/delete/move/rename content pages; rewrite claims; invent a relationship from topical similarity alone; mass-retag without review; introduce uncontrolled tags.

## Relationship vocabulary

Use only schema-approved values. Recommended baseline:

- `related-to` — explicit thematic connection;
- `supports` — source provides evidence or foundation for target;
- `depends-on` — source requires target;
- `part-of` — source is a component of target;
- `supersedes` — source replaces or updates target while history remains;
- `contradicts` — sourced claims are in tension.

Prefer a specific relationship to `related-to`, but only when evidence supports direction and meaning.

## Procedure

1. Read schema, profile, index, and graph-health/catalog dashboards. Completion: controlled tags and relation types are known.
2. Collect candidate neighborhoods from shared `sources`, typed relationship fields, `tags`, `lg_interests`, `file.inlinks`, and `file.outlinks`. Completion: every grouping names its observable basis.
3. Separate structural evidence from thematic judgment. Shared links are structural; similar prose is a human/LLM judgment. Completion: no vector-similarity claim appears.
4. Propose 1–3 controlled hierarchical tags per coherent neighborhood and explicit relationship candidates with evidence. Completion: each candidate names both pages and a source/context.
5. Resolve exact page titles. Apply only high-confidence tags and relationships; leave weaker thematic suggestions in the run record for review. Completion: no content prose changed.
6. Where reciprocal `related` metadata is the local convention, update both sides in the same batch. Directional types such as `supports` need not be reciprocal. Completion: relationship semantics are internally consistent.
7. Re-open dashboards and verify no malformed tags, duplicate links, or unresolved targets were introduced. Update run/log. Completion: actual mutations reconcile.

## Pitfalls

- Dataview traverses declared metadata and Obsidian links; it does not infer hidden semantics.
- High-degree hubs can be generic index pages rather than meaningful concepts.
- Shared source does not automatically mean two pages are related.
- Tags are navigation infrastructure. Add new top-level tags to the schema before use.

## Verification

Confirm only tag/relationship fields changed; raw and page prose are untouched; all targets resolve; tags belong to the controlled taxonomy; directional relationships use the correct orientation; and every mutation is logged.
