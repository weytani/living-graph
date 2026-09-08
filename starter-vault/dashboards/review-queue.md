---
title: Review Queue
type: dashboard
status: active
tags: [system/dashboard]
---

# Review Queue

```dataview
TABLE WITHOUT ID
  file.link AS Page,
  type AS Type,
  status AS Status,
  confidence AS Confidence,
  updated AS Updated
FROM "wiki"
WHERE needs_review = true OR status = "review" OR confidence = "low"
SORT updated ASC
```

## Unresolved contradictions

```dataview
TABLE WITHOUT ID file.link AS Contradiction, sources AS Sources, related AS Related
FROM "wiki"
WHERE type = "contradiction" AND status != "resolved"
SORT updated ASC
```
