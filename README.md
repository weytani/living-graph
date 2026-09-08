# Living Graph — an LLM Wiki supplement

Living Graph is a dependency-free operating layer for [Andrej Karpathy's LLM Wiki](https://gist.github.com/karpathy/442a6bf555914893e9891c11519de94f). It does not replace the original idea. It adds explicit worker roles, least-agency guardrails, frontmatter contracts, reusable templates, human review gates, and Obsidian views.

The original Python/Roam implementation remains in `src/` as design history. The portable handoff is the Markdown-only package documented here.

## What “dependency-free” means

The operating system is Markdown instructions and files. It requires no Python package, API, embedding model, vector database, MCP server, shell script, or specific LLM vendor. In Obsidian, the only assumed community plugin is **Dataview**. Optional `.base` files are included for users who enable Obsidian's Bases core plugin; equivalent Dataview dashboards are the supported baseline.

## Start here

1. Give your LLM agent `upstream/KARPATHY-LLM-WIKI.md`.
2. Immediately after it, give the agent `LLM-WIKI-SUPPLEMENT.md`.
3. Copy the contents of `starter-vault/` into the root of the wiki described by Karpathy.
4. Complete `profile/user-profile.md` before the first ingest.
5. Keep `schema/living-wiki-schema.md` as the local contract and adapt its allowed values deliberately.
6. Use the role skills in `skills/` directly, or ask the orchestrator to run a full maintenance pass.

## Included roles

| Skill | Authority | Purpose |
|---|---|---|
| `living-wiki-curator` | create + additive edit; no delete | Ingest sources, resolve entities, update compiled pages |
| `living-wiki-distiller` | create epistemic pages only; no edit/delete | Surface assumptions, decisions, constraints, contradictions, syntheses |
| `living-wiki-janitor` | repair existing pages; deletion requires review | Validate metadata, links, duplicates, stubs, and stale claims |
| `living-wiki-surveyor` | tags and relationships only | Map structural/thematic neighborhoods without embeddings |
| `living-wiki-orchestrator` | coordinates roles; inherits no extra authority | Run roles sequentially and abort on failure |

Each skill repeats its own safety boundary, so no skill requires another skill to be installed or loaded.

## Recommended wiki layout

```text
wiki-root/
├── raw/                     # immutable source material
├── wiki/
│   ├── entities/
│   ├── concepts/
│   ├── comparisons/
│   ├── epistemic/
│   └── queries/
├── profile/user-profile.md  # ingestion relevance contract
├── schema/living-wiki-schema.md
├── templates/
├── dashboards/              # Dataview baseline
├── bases/                   # optional Obsidian Bases views
├── runs/                    # append-only agent run records
├── index.md
└── log.md
```

Paths are recommendations, not a replacement for an existing wiki schema. If a wiki already exists, its local schema wins unless the user explicitly migrates it.

## Design lineage

A file-by-file audit and the rewrite trade-offs are documented in `docs/LIVING-GRAPH-SKILL-REWRITE.md`.

The role split and guardrails are adapted from this repository's Roam implementation:

- Curator: analyze → resolve → interlink → enrich
- Distiller: distill → resolve → populate → enrich
- Janitor: scan → deterministic repair → ambiguous review → contextual enrichment
- Surveyor: collect → group → label → relate
- Orchestrator: sequential execution, mutation log, abort on first failure

The rewrite intentionally drops Roam APIs, Anthropic-specific tool calls, Ollama, Milvus, HDBSCAN, Leiden, NumPy, and scheduled Python execution. Dataview and native wikilinks replace machine-specific graph traversal.

## License and upstream note

The repository's own assets are intended as a supplement. `upstream/KARPATHY-LLM-WIKI.md` is a sourced snapshot of Karpathy's public idea file, included for context and attribution; consult the canonical gist for updates and its applicable terms.
