---
title: Ingestion Queue
type: dashboard
status: active
tags: [system/dashboard]
---

# Ingestion Queue

```dataview
TABLE WITHOUT ID
  file.link AS Source,
  interest_score AS Interest,
  profile_topics AS "Profile topics",
  created AS Added,
  needs_review AS Review
FROM ""
WHERE type = "source" AND agent_state = "unprocessed"
SORT interest_score DESC, created ASC
```
