---
title: Knowledge Catalog
type: summary
tags: [system/dashboard]
schema: living-graph/v1
lg_kind: dashboard
lg_status: active
---

# Knowledge Catalog

```dataview
TABLE WITHOUT ID
  file.link AS Page,
  type AS Type,
  lg_kind AS Kind,
  lg_status AS Status,
  confidence AS Confidence,
  lg_relevance AS Relevance,
  updated AS Updated
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics"
SORT lg_relevance DESC, updated DESC
```

## Recently updated

```dataview
LIST
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics"
WHERE updated != null
SORT updated DESC
LIMIT 20
```
