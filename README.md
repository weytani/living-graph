# Living Graph — an LLM Wiki supplement

Living Graph is a dependency-free operating overlay for [Andrej Karpathy's LLM Wiki](https://gist.github.com/karpathy/442a6bf555914893e9891c11519de94f). It does not replace the original idea, schema, or directory structure. It adds explicit worker roles, least-agency guardrails, interest-aware intake, namespaced frontmatter, reusable templates, review gates, and Obsidian views.

The original Python/Roam implementation remains in `src/` as design history. The portable handoff is the Markdown-only package documented here.

## What “dependency-free” means

The operating system is Markdown instructions and files. It requires no Python package, API, embedding model, vector database, MCP server, shell script, or specific LLM vendor. In Obsidian, the only assumed community plugin is **Dataview**. Optional `.base` files are included for users who enable Obsidian's Bases core plugin; equivalent Dataview dashboards are the supported baseline. Core Templates is optional—the files can be copied manually.

## Start here

1. Give your LLM agent `upstream/KARPATHY-LLM-WIKI.md`.
2. Immediately after it, give the agent `LLM-WIKI-SUPPLEMENT.md`.
3. Initialize Karpathy's normal root-level `raw/`, `entities/`, `concepts/`, `comparisons/`, `queries/`, `SCHEMA.md`, `index.md`, and `log.md` if they do not already exist.
4. Copy `starter-vault/_meta/living-graph/` into that wiki's `_meta/living-graph/` folder.
5. Complete `_meta/living-graph/profile/user-profile.md` before the first ingest.
6. Merge the supplement's conventions into `SCHEMA.md` deliberately; the existing local schema remains authoritative.
7. Use the role skills in `skills/` directly, or ask the orchestrator to run a full maintenance pass.

Removing `_meta/living-graph/` and the optional `epistemics/` extension leaves an ordinary Karpathy-style LLM Wiki. The overlay never creates a second `raw/`, `entities/`, `concepts/`, `comparisons/`, or `queries/` tree.

## Included roles

| Skill | Authority | Purpose |
|---|---|---|
| `living-wiki-curator` | create + additive edit; no delete | Ingest sources, resolve entities, update compiled pages |
| `living-wiki-distiller` | create epistemic pages only; no edit/delete | Surface assumptions, decisions, constraints, contradictions, syntheses |
| `living-wiki-janitor` | repair existing pages; deletion requires review | Validate metadata, links, duplicates, stubs, and stale claims |
| `living-wiki-surveyor` | tags and relationships only | Map structural/thematic neighborhoods without embeddings |
| `living-wiki-orchestrator` | coordinates roles; inherits no extra authority | Run roles sequentially and abort on failure |

Each skill repeats its own safety boundary, so no skill requires another skill to be installed or loaded.

## Resulting wiki layout

```text
wiki-root/
├── SCHEMA.md                 # Karpathy's canonical local schema
├── index.md                  # Karpathy's canonical content index
├── log.md                    # Karpathy's canonical append-only log
├── raw/                      # immutable source material
├── entities/                 # existing LLM Wiki layer
├── concepts/
├── comparisons/
├── queries/
├── epistemics/               # optional Living Graph extension
│   ├── assumptions/
│   ├── decisions/
│   ├── constraints/
│   ├── contradictions/
│   └── syntheses/
└── _meta/living-graph/       # removable overlay
    ├── schema/
    ├── profile/
    ├── intake/
    ├── templates/
    ├── dashboards/
    ├── bases/
    └── runs/
```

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
