---
title: Ingestion Queue
type: summary
tags: [system/dashboard]
schema: living-graph/v1
lg_kind: dashboard
lg_status: active
---

# Ingestion Queue

```dataview
TABLE WITHOUT ID
  file.link AS Source,
  raw_source AS Raw,
  lg_relevance AS Relevance,
  lg_interests AS Interests,
  lg_status AS Disposition,
  created AS Added,
  lg_review AS Review
FROM "_meta/living-graph/intake"
WHERE lg_kind = "source-record" AND lg_agent_state = "unprocessed"
SORT lg_relevance DESC, created ASC
```
