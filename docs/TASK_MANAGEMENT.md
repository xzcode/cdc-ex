# Task editing and copying

The task details page provides Edit task and Copy task. An unstarted DRAFT with no task recovery directory can change its endpoints, capture mode, explicit resource selectors, mapping and resource budgets. Previously started or recovered tasks can change display name and group only; use the existing stopped-task resource-limit endpoint for resource budgets. Changing the capture definition in place would invalidate the generation contract and is refused. Copy a task into a new independent ID and destination instead.

The copy form reuses saved encrypted connection references, but never reads or displays stored credentials and never copies journal files, native offsets, task identity fences, errors, or historical delivery counts. The new task is DRAFT; the ordinary preflight and start action are required. Select a distinct target resource; when reusing the source connection, choose a different replication client ID, slot or consumer group where required. For aliases of physical databases the normal real-resource preflight remains authoritative. No automatic DDL or resnapshot of a running generation.

## API

GET /api/tasks/{id} returns definitionRevision (opaque revision of the saved definition), definitionEditable (server-side permission hint), source/sink overrides, and resolved resource budgets.

- PUT /api/tasks/{id}/metadata with {name, group, revision}. Safe even while running; no-op edits do not write.
- PUT /api/tasks/{id}/definition with {definition, revision}. Same immutable task ID; DRAFT without recovery state only. Existing validation identities are invalidated.
- POST /api/tasks/{id}/copy with {definition, revision}. New ID and distinct destination. Creates a stopped task only.

Use the revision from the latest GET. Stale revisions are rejected rather than overwriting another user's changes. No task-count limit is added. The definition body is identical to single/batch create; mapping rules and resource overrides are validated by the same backend. A preflight that finishes after a definition or connection changes cannot persist stale validation identities.
