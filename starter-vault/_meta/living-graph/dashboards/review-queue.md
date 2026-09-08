---
title: Review Queue
type: summary
tags: [system/dashboard]
schema: living-graph/v1
lg_kind: dashboard
lg_status: active
---

# Review Queue

```dataview
TABLE WITHOUT ID
  file.link AS Page,
  type AS Type,
  lg_kind AS Kind,
  lg_status AS Status,
  confidence AS Confidence,
  lg_review_reason AS Reason,
  updated AS Updated
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics" OR "_meta/living-graph/intake"
WHERE lg_review = true OR lg_status = "review" OR confidence = "low"
SORT updated ASC
```

## Unresolved contradictions

```dataview
TABLE WITHOUT ID file.link AS Contradiction, sources AS Sources, contradictions AS Tensions
FROM "epistemics"
WHERE lg_kind = "contradiction" AND lg_status != "resolved"
SORT updated ASC
```
