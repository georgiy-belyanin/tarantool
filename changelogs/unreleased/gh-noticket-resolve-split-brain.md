## feature/replication

* Introduced the `box.ctl.resolve_split_brain(leader_uuid)` function. It drops
  the transactions that the given leader doesn't have, so the instance can
  follow the leader after a split-brain. The instance exits and on the next
  start cuts its journal or, if it isn't possible, rebootstraps.
  The dropped data is kept in `.split-brain-backup-*` directories.
