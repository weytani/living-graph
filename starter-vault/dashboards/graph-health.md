---
title: Graph Health
type: dashboard
status: active
tags: [system/dashboard]
---

# Graph Health

## Orphans

```dataview
TABLE WITHOUT ID file.link AS Page, type AS Type, status AS Status
FROM "wiki"
WHERE length(file.inlinks) = 0
SORT type ASC, file.name ASC
```

## Missing required metadata

```dataview
TABLE WITHOUT ID file.link AS Page, type, status, confidence, sources
FROM "wiki"
WHERE title = null OR type = null OR status = null OR confidence = null OR sources = null OR related = null OR agent_state = null
SORT file.name ASC
```

## Stale active pages

```dataview
TABLE WITHOUT ID file.link AS Page, type AS Type, updated AS Updated, confidence AS Confidence
FROM "wiki"
WHERE status = "active" AND updated != null AND date(today) - date(updated) > dur(180 days)
SORT updated ASC
```

## Broken outgoing links

```dataviewjs
for (const p of dv.pages('"wiki"')) {
  const missing = p.file.outlinks.filter(l => !dv.page(l.path));
  if (missing.length) dv.paragraph(`${p.file.link}: ${missing.join(", ")}`);
}
```

The final block uses DataviewJS, which ships with Dataview. If DataviewJS is disabled, inspect unresolved links through Obsidian's outgoing-links pane instead.
