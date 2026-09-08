# Living Graph review and skill-rewrite design

## Review scope

The existing repository is a Roam-specific Python implementation with four workers and a sequential orchestrator. This review preserves the intent while separating it from its runtime dependencies.

## Functional map

| Existing behavior | Source | Portable equivalent |
|---|---|---|
| Curator analyzes, resolves, interlinks, enriches, then marks input processed | `src/living_graph/curator.py` | `skills/living-wiki-curator/SKILL.md` |
| Distiller extracts assumptions, decisions, constraints, contradictions, and syntheses | `src/living_graph/distiller.py`, `src/living_graph/llm.py` | `skills/living-wiki-distiller/SKILL.md` plus epistemic template |
| Janitor scans, deterministically repairs, flags ambiguity, repairs links, and enriches stubs | `src/living_graph/janitor.py`, `src/living_graph/validation.py` | `skills/living-wiki-janitor/SKILL.md` plus health/review dashboards |
| Surveyor groups by semantic/structural similarity, labels clusters, and writes relationships | `src/living_graph/surveyor.py`, `src/living_graph/clustering.py` | `skills/living-wiki-surveyor/SKILL.md` using declared links and Dataview only |
| Orchestrator runs Curator → Distiller → Janitor → Surveyor and aborts on failure | `src/living_graph/orchestrator.py` | `skills/living-wiki-orchestrator/SKILL.md` plus run-record template |
| Ontology defines namespaces, required attributes, and statuses | `src/living_graph/ontology.py` | `starter-vault/_meta/living-graph/schema/living-wiki-schema.md` |
| Hard worker permission matrix | `src/living_graph/scope.py` | Repeated authority block in every standalone skill and supplement |
| Case-insensitive deduplication and fuzzy candidates | `src/living_graph/entity_resolution.py` | Resolve-before-create procedure; fuzzy matches require review |
| Bidirectional `Related::` wiring | `src/living_graph/interlinking.py` | Wikilinks/backlinks plus explicit `related` metadata |
| Structured mutation history | `src/living_graph/mutation_log.py` | `_meta/living-graph/runs/`, run template, and root `log.md` |
| Owner profile affects relevance filtering | `src/living_graph/curator.py`, `src/living_graph/distiller.py` | Detailed profile and 0–3 ingestion scoring rubric |

## Important findings in the original implementation

1. Runtime coupling is substantial. Core operation requires Python, Roam API credentials, Anthropic, and `requests`; Surveyor additionally requires Ollama, Milvus Lite, HDBSCAN, igraph, Leiden, NumPy, and scikit-learn (`pyproject.toml`).
2. Scope checks are hard failures, which is good, but the conceptual matrix is not a complete review system. Janitor can delete an LLM-classified stub, and the original flow has no synchronous human approval gate (`src/living_graph/janitor.py`).
3. The profile page is hard-coded to `Convention/David's Preferences`, making the workflow owner-specific rather than portable (`curator.py`, `distiller.py`).
4. The Surveyor writes a generic `Related::` link while discarding the typed relationship and reasoning returned by the LLM (`surveyor.py`, `llm.py`).
5. Surveyor incremental state uses Python's process-randomized `hash(text)`, so hashes are not stable across interpreter processes (`surveyor.py`).
6. Validation documents `malformed_attr` but does not implement that check; its comment claims ten issue types while the listed mapping contains nine and the deterministic scanner emits fewer (`validation.py`).
7. Existing end-to-end tests exercise a live Roam graph. That verifies integration but makes the system difficult to hand off safely and reproducibly (`tests/conftest.py` and `tests/*_e2e.py`).
8. Templates and machine-queryable frontmatter are implicit in the Roam ontology rather than first-class portable assets. This limits portability to Obsidian.
9. `ScopeEnforcer` protects only call sites that invoke it; direct `RoamClient` writes bypass the matrix. Curator, Distiller, and interlinking paths contain unchecked writes (`scope.py`, `client.py`, `curator.py`, `distiller.py`, `interlinking.py`).
10. Unknown or mistyped page types can bypass validation entirely; nested attributes, duplicate attributes, and empty required values are not reliably detected (`validation.py`).
11. Universal status-correction keys use capitalization inconsistent with lowercased lookup, while permissive prefix matching can map an empty status to the first valid value (`validation.py`).
12. Fuzzy matching exists but `resolve_or_create` never invokes it, so near-duplicates can still be created (`entity_resolution.py`).
13. Bidirectional link updates are sequential rather than transactional and do not validate target existence, namespace, or relationship type (`interlinking.py`).
14. There is no dry-run, transaction, rollback, idempotency key, pre-mutation logging guarantee, or confidence gate. Logging failures can leave unrecorded mutations, and worker failures can leave child runs marked `running` (`mutation_log.py`, `orchestrator.py`, worker pipelines).
15. The orchestrator nests worker runs but discards child run identifiers when aggregating results, weakening traceability (`orchestrator.py`).

## Rewrite decisions

- Keep Karpathy's original root-level wiki structure canonical and place all removable operational assets under `_meta/living-graph/`.
- Keep Karpathy's original LLM Wiki idea file present and clearly upstream.
- Make `LLM-WIKI-SUPPLEMENT.md` the operational prompt layered after the original.
- Implement each worker as a standalone skill with its own boundary, so loading one never depends on loading another.
- Use Markdown, YAML frontmatter, wikilinks, and Dataview as the supported baseline.
- Treat Obsidian Bases as optional presentation; pair every Base with a Dataview-supported workflow.
- Replace semantic/vector clustering with honest structural and metadata neighborhoods. Do not mislabel Dataview traversal as embedding similarity.
- Add a synchronous review gate for destructive, ambiguous, schema-changing, contradiction-resolving, mass-retagging, or large-batch actions.
- Preserve typed relationships and provenance in metadata rather than flattening every edge to `related`.
- Make the user profile a portable ingestion-time interest contract with explicit scoring, evidence preferences, active questions, and privacy boundaries.

## Non-goals

This rewrite does not emulate a scheduler, vector search, remote API, or background daemon. Those are optional future adapters, not requirements of the knowledge architecture. It also does not change the original Python implementation; that code remains as provenance and design history.
