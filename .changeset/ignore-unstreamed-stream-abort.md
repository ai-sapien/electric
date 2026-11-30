---
'@core/sync-service': patch
---

Ignore a Stream Abort ('A') message instead of crash-looping. Electric requests proto_version 1 and never receives streamed transactions, but Postgres 18.0-18.6 send Stream Abort for a large aborted transaction whose subtransactions wrote rows (bug #19616, fixed in 18.7), which left the replication slot stuck.
