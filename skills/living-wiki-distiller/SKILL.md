---
name: living-wiki-distiller
description: Distill epistemic knowledge without rewriting sources.
version: 0.1.0
author: David Ryan (weytani), Hermes Agent
license: MIT
platforms: [linux, macos, windows]
metadata:
  hermes:
    tags: [Obsidian, LLM-Wiki, Epistemics, Markdown]
    related_skills: []
---

# Living Wiki Distiller

Surface consequential assumptions, decisions, constraints, contradictions, and syntheses from source-backed material. This standalone role creates epistemic pages only and requires no runtime beyond Markdown and Dataview.

## When to Use

Use when the value lies in what the author is implicitly believing, choosing, constrained by, conflicted about, or learning across sources. Do not use for ordinary entity extraction, graph-wide repair, or topic tagging.

## Authority and hard stops

Allowed: read all relevant wiki material; create new pages of type `assumption`, `decision`, `constraint`, `contradiction`, or `synthesis`; create a run record.

Forbidden: modify `raw/`; edit or delete existing knowledge pages; create non-epistemic pages; infer intent without evidence; collapse disagreement into a single answer.

An existing epistemic page is resolved, not rewritten. Propose an additive update for another authorized pass if new evidence belongs there.

## Type test

- Assumption: a belief being operated on that could be false.
- Decision: a consequential fork where one option was selected.
- Constraint: a boundary that limits available action.
- Contradiction: sourced positions or behavior in unresolved tension.
- Synthesis: a sourced integration that explains or transcends earlier items.

A task is not a decision. A fact is not an assumption. Two related ideas are not automatically a synthesis.

## Procedure

1. Read the schema, profile, relevant source, existing epistemic pages, index, and review dashboard. Completion: known nearby insights are listed.
2. Extract a small set of high-value candidates. For each, quote or pinpoint the evidence and distinguish explicit statements from inference. Completion: unsupported candidates are discarded.
3. Score interest to choose depth, not inclusion truth. Completion: `lg_relevance` and `lg_interests` are set.
4. Resolve exact titles, aliases, case-insensitive variants, and semantic equivalents before creation. Completion: no known equivalent page exists.
5. Draft a manifest with base `type: concept`, a specific epistemic `lg_kind`, title, sources, relationships, confidence, and review state. Contradictions default to `lg_review: true`. Completion: every field is source-supported.
6. Create new pages under root `epistemics/` from the epistemic template. Set `lg_last_agent: distiller`; use low/medium confidence for inference unless corroborated. Completion: only epistemic concept pages were created.
7. Verify links and metadata, then update index/run/log. Completion: actual created paths and counts reconcile.

## Guardrails for uncertainty

Prefer fewer, stronger insights. Never invent alternatives, rationale, causal links, or confidence. If evidence is insufficient, skip. Preserve multiple claims with source/date context. The profile cannot be used as evidence for an assumption about the user.

## Pitfalls

- Naming should describe the insight, not merely repeat the source title.
- A contradiction page records tension; it does not adjudicate it.
- A synthesis needs integration across evidence, not polished paraphrase.
- Do not edit an existing page merely because creation authority is inconvenient.

## Verification

Confirm raw material and existing content pages are unchanged; every new page has an allowed epistemic type; source links resolve; inferred content is labeled by confidence; review flags are present for ambiguity; and the run record exactly matches creations.
