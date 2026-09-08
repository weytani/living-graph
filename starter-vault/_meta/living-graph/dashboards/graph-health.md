---
title: Graph Health
type: summary
tags: [system/dashboard]
schema: living-graph/v1
lg_kind: dashboard
lg_status: active
---

# Graph Health

## Orphans

```dataview
TABLE WITHOUT ID file.link AS Page, type AS Type, lg_kind AS Kind, lg_status AS Status
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics"
WHERE length(file.inlinks) = 0
SORT type ASC, file.name ASC
```

## Missing required metadata

```dataview
TABLE WITHOUT ID file.link AS Page, type, lg_kind, confidence, sources
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics"
WHERE title = null OR type = null OR schema = null OR lg_kind = null OR confidence = null OR sources = null
SORT file.name ASC
```

## Stale active pages

```dataview
TABLE WITHOUT ID file.link AS Page, lg_kind AS Kind, updated AS Updated, confidence AS Confidence
FROM "entities" OR "concepts" OR "comparisons" OR "queries" OR "epistemics"
WHERE lg_status = "active" AND updated != null AND date(today) - date(updated) > dur(180 days)
SORT updated ASC
```

## Broken outgoing links

```dataviewjs
const roots = ['"entities"', '"concepts"', '"comparisons"', '"queries"', '"epistemics"'];
for (const p of dv.pages(roots.join(" or "))) {
  const missing = p.file.outlinks.filter(l => !dv.page(l.path));
  if (missing.length) dv.paragraph(`${p.file.link}: ${missing.join(", ")}`);
}
```

DataviewJS ships with Dataview. If disabled, inspect unresolved links through Obsidian's outgoing-links pane.
