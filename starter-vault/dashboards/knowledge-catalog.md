---
title: Knowledge Catalog
type: dashboard
status: active
tags: [system/dashboard]
---

# Knowledge Catalog

```dataview
TABLE WITHOUT ID
  file.link AS Page,
  type AS Type,
  status AS Status,
  confidence AS Confidence,
  interest_score AS Interest,
  updated AS Updated
FROM "wiki"
WHERE type != null
SORT interest_score DESC, updated DESC
```

## Recently updated

```dataview
LIST
FROM "wiki"
WHERE updated != null
SORT updated DESC
LIMIT 20
```
