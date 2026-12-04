/*
 * SPDX-License-Identifier: BSD-2-Clause
 *
 * Copyright 2010-2026, Tarantool AUTHORS, please see AUTHORS file.
 */
#pragma once

#include <stdbool.h>
#include <stdint.h>

#if defined(__cplusplus)
extern "C" {
#endif /* defined(__cplusplus) */

struct tt_uuid;
struct vclock;
struct vclock_c;

/**
 * Remember to drop the rows ahead of the boundary and exit. The job is done by
 * split_brain_repair() on the next start. The leader row is the one rejected by
 * this instance, so only the instances with the leader's history have it.
 */
int
split_brain_schedule_repair(const struct vclock *boundary,
			    const struct vclock_c *leader_row);

/**
 * The leader has no xlogs to continue from the cut, so exit to rebootstrap on
 * the next start.
 */
int
split_brain_schedule_rebootstrap(void);

/**
 * Finish the current repair with another leader. Only the instances with the
 * new leader's history have its vclock.
 */
int
split_brain_change_leader(const struct vclock *leader_vclock);

/**
 * Do the scheduled repair, if any: cut the journal or, when that is impossible,
 * move all the data to a backup to rebootstrap the instance. Must be called
 * before the engines scan their directories.
 */
int
split_brain_repair(void);

/**
 * UUID of this instance if its data was moved to a backup and it has to join
 * an existing leader, NULL otherwise.
 */
const struct tt_uuid *
split_brain_rebootstrap_uuid(void);

/** Log why the instance can't finish the rebootstrap. */
void
split_brain_report_waiting(void);

/** The instance has joined the leader and saved its data. */
int
split_brain_on_rebootstrap(void);

/**
 * The repaired instance hasn't got the leader's history yet. It must neither
 * write anything nor follow the peers without this history.
 */
bool
split_brain_is_pending(void);

/** Whether the owner of the vclock has the leader's history. */
bool
split_brain_is_resolved_in(const struct vclock *vclock);

/** The last LSN of this instance used before the repair. */
int64_t
split_brain_last_lsn(void);

/** The instance has got the leader's history and won't reuse its old LSNs. */
int
split_brain_finish(void);

#if defined(__cplusplus)
} /* extern "C" */
#endif /* defined(__cplusplus) */
