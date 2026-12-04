/*
 * SPDX-License-Identifier: BSD-2-Clause
 *
 * Copyright 2010-2026, Tarantool AUTHORS, please see AUTHORS file.
 */
#include "split_brain.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "box.h"
#include "cfg.h"
#include "error.h"
#include "fiber.h"
#include "fio.h"
#include "iproto_constants.h"
#include "lua/utils.h"
#include "memtx_sort_data.h"
#include "path_lock.h"
#include "replication.h"
#include "say.h"
#include "tt_static.h"
#include "tt_uuid.h"
#include "xlog.h"
#include "xrow.h"

enum {
	/** Enough for two vclocks and several numbers. */
	MARKER_LEN_MAX = 2 * VCLOCK_STR_LEN_MAX + 512,
	/** Enough for a backup directory name with a timestamp. */
	BACKUP_NAME_MAX = 64,
};

/** What is left to do. */
enum repair_stage {
	/** Nothing. */
	REPAIR_NONE,
	/** Prepare the cut journal. */
	REPAIR_CUT,
	/** Replace the old files with the cut journal. */
	REPAIR_REPLACE,
	/** Move the data to a backup and join the leader. */
	REPAIR_REBOOTSTRAP,
	/** Get the leader's history and skip the used LSNs. */
	REPAIR_SYNC,
	repair_stage_MAX,
};

/** Names of the stages in the marker. */
static const char *const repair_stage_strs[] = {
	"none", "cut", "replace", "rebootstrap", "sync",
};

/** Contents of the marker file, which keeps the repair between restarts. */
struct repair {
	/** Current stage. */
	enum repair_stage stage;
	/** UUID of this instance. */
	struct tt_uuid uuid;
	/** ID of this instance. */
	uint32_t id;
	/** The last LSN of this instance before all the repairs. */
	int64_t last_lsn;
	/** Only the instances with the leader's history have it. */
	struct vclock leader_vclock;
	/** The last point where the history is the same as the leader's one. */
	struct vclock boundary;
	/** Name of the backup directories. */
	char backup_name[BACKUP_NAME_MAX];
	/** Signature of the journal file to cut, -1 if there is none. */
	int64_t cut_signature;
};

/** The current repair. */
static struct repair repair;

/** Choose a new name for the backup directories. */
static void
set_backup_name(struct repair *r)
{
	struct timespec now;
	clock_gettime(CLOCK_REALTIME, &now);
	struct tm tm;
	size_t len = strftime(r->backup_name, sizeof(r->backup_name),
			      ".split-brain-backup-%Y%m%dT%H%M%S",
			      gmtime_r(&now.tv_sec, &tm));
	/* The instance may be restarted within a second. */
	snprintf(r->backup_name + len, sizeof(r->backup_name) - len, ".%09ld",
		 now.tv_nsec);
}

static const char *
marker_path(void)
{
	return tt_sprintf("%s/split_brain.marker", cfg_gets("wal_dir"));
}

static int
fsync_dir(const char *path)
{
	int fd = open(path, O_RDONLY);
	int rc = fd < 0 ? -1 : fsync(fd);
	if (rc != 0)
		diag_set(SystemError, "failed to sync %s", path);
	if (fd >= 0)
		close(fd);
	return rc;
}

static int
marker_save(const struct repair *r)
{
	char text[MARKER_LEN_MAX], path[PATH_MAX], tmp[PATH_MAX];
	snprintf(text, sizeof(text),
		 "%s %s %u %lld %s %lld\n%s\n%s\n",
		 repair_stage_strs[r->stage], tt_uuid_str(&r->uuid), r->id,
		 (long long)r->last_lsn, r->backup_name,
		 (long long)r->cut_signature, vclock_to_string(&r->boundary),
		 vclock_to_string(&r->leader_vclock));
	snprintf(path, sizeof(path), "%s", marker_path());
	snprintf(tmp, sizeof(tmp), "%s%s", path, inprogress_suffix);
	int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	int rc = fd < 0 ? -1 : fio_writen(fd, text, strlen(text));
	if (rc == 0)
		rc = fsync(fd);
	if (fd >= 0)
		close(fd);
	if (rc != 0 || rename(tmp, path) != 0) {
		diag_set(SystemError, "failed to save %s", path);
		return -1;
	}
	return fsync_dir(cfg_gets("wal_dir"));
}

static int
marker_load(struct repair *r)
{
	const char *path = marker_path();
	FILE *f = fopen(path, "r");
	if (f == NULL) {
		diag_set(SystemError, "failed to open %s", path);
		return -1;
	}
	char stage[16], uuid[UUID_STR_LEN + 1];
	char boundary[VCLOCK_STR_LEN_MAX + 1];
	char leader_vclock[VCLOCK_STR_LEN_MAX + 1];
	long long last_lsn, cut_signature;
	int count = fscanf(f, "%15s %36s %u %lld %63s %lld ", stage, uuid,
			   &r->id, &last_lsn, r->backup_name, &cut_signature);
	bool ok = count == 6 &&
		  fgets(boundary, sizeof(boundary), f) != NULL &&
		  fgets(leader_vclock, sizeof(leader_vclock), f) != NULL;
	fclose(f);
	if (ok) {
		boundary[strcspn(boundary, "\n")] = '\0';
		leader_vclock[strcspn(leader_vclock, "\n")] = '\0';
		r->last_lsn = last_lsn;
		r->cut_signature = cut_signature;
		r->stage = STR2ENUM(repair_stage, stage);
		vclock_create(&r->boundary);
		vclock_create(&r->leader_vclock);
		ok = r->stage != REPAIR_NONE && r->stage != repair_stage_MAX &&
		     r->id < VCLOCK_MAX &&
		     tt_uuid_from_string(uuid, &r->uuid) == 0 &&
		     vclock_from_string(&r->boundary, boundary) == 0 &&
		     vclock_from_string(&r->leader_vclock, leader_vclock) == 0;
	}
	if (!ok) {
		diag_set(ClientError, ER_SPLIT_BRAIN,
			 tt_sprintf("malformed %s", path));
		return -1;
	}
	return 0;
}

static int
exit_f(va_list ap)
{
	(void)ap;
	if (!fiber_is_cancelled())
		tarantool_lua_exit_function(EXIT_FAILURE);
	return 0;
}

/** Save the marker and exit. */
static int
schedule_repair(const struct repair *r)
{
	struct fiber *f = fiber_new_system("split_brain_exit", exit_f);
	if (f == NULL)
		return -1;
	if (marker_save(r) != 0) {
		fiber_cancel(f);
		return -1;
	}
	fiber_wakeup(f);
	return 0;
}

int
split_brain_schedule_repair(const struct vclock *boundary,
			    const struct vclock_c *leader_row)
{
	struct repair r;
	memset(&r, 0, sizeof(r));
	r.stage = REPAIR_CUT;
	r.uuid = INSTANCE_UUID;
	r.id = instance_id;
	/* The LSNs dropped by an unfinished repair can't be reused either. */
	r.last_lsn = MAX(repair.last_lsn,
			 vclock_get(instance_vclock, instance_id));
	vclock_create(&r.leader_vclock);
	vclock_reset(&r.leader_vclock, leader_row->id, leader_row->lsn);
	r.cut_signature = -1;
	set_backup_name(&r);
	vclock_copy(&r.boundary, boundary);
	if (schedule_repair(&r) != 0)
		return -1;
	say_crit("vclock of this instance is %s, the leader has only %s, "
		 "exiting to drop the rest on the next start",
		 vclock_to_string(instance_vclock), vclock_to_string(boundary));
	return 0;
}

int
split_brain_schedule_rebootstrap(void)
{
	assert(repair.stage == REPAIR_SYNC);
	struct repair r = repair;
	r.stage = REPAIR_REBOOTSTRAP;
	if (schedule_repair(&r) != 0)
		return -1;
	say_crit("the leader has removed the xlogs after %s, exiting to "
		 "rebootstrap on the next start",
		 vclock_to_string(instance_vclock));
	return 0;
}

int
split_brain_change_leader(const struct vclock *leader_vclock)
{
	struct repair r = repair;
	vclock_copy(&r.leader_vclock, leader_vclock);
	if (marker_save(&r) != 0)
		return -1;
	repair = r;
	say_info("the repair goes on with the leader at %s",
		 vclock_to_string(leader_vclock));
	return 0;
}

/** Move the file to the backup inside its directory. */
static int
move_file(const char *path, const char *backup_name)
{
	char dst[PATH_MAX];
	const char *name = strrchr(path, '/') + 1;
	snprintf(dst, sizeof(dst), "%.*s%s/%s", (int)(name - path), path,
		 backup_name, name);
	if (mkdirpath(dst) != 0 || rename(path, dst) != 0) {
		diag_set(SystemError, "failed to move %s to %s", path, dst);
		return -1;
	}
	say_info("moved %s to %s", path, dst);
	return 0;
}

/** Sync the directory and the backup inside it, if any. */
static int
sync_backup(const char *dir, const char *backup_name)
{
	const char *backup = tt_sprintf("%s/%s", dir, backup_name);
	if (access(backup, F_OK) == 0 && fsync_dir(backup) != 0)
		return -1;
	return fsync_dir(dir);
}

/** What to keep in the journal. */
struct journal_scan {
	/** Number of transactions to keep in the file to cut. */
	int64_t keep_count;
	/** Number of dropped transactions. */
	int64_t dropped_count;
};

static int
scan_xlog(const char *path, int64_t signature, struct repair *r,
	  struct journal_scan *scan)
{
	struct xlog_cursor cursor;
	if (xlog_cursor_open(&cursor, path) != 0)
		return -1;
	/* The instance might have written something after the scheduling. */
	r->last_lsn = MAX(r->last_lsn, vclock_get(&cursor.meta.vclock, r->id));
	struct xrow_header row;
	int64_t count = 0;
	bool is_ahead = false;
	int rc;
	while ((rc = xlog_cursor_next(&cursor, &row, false)) == 0) {
		if (row.replica_id == r->id)
			r->last_lsn = MAX(r->last_lsn, row.lsn);
		if (row.replica_id != 0 &&
		    row.lsn > vclock_get(&r->boundary, row.replica_id))
			is_ahead = true;
		if (!row.is_commit)
			continue;
		if (is_ahead && r->cut_signature < 0) {
			r->cut_signature = signature;
			scan->keep_count = count;
		}
		if (r->cut_signature >= 0 && row.type != IPROTO_RAFT)
			scan->dropped_count++;
		count++;
		is_ahead = false;
	}
	xlog_cursor_close(&cursor, false);
	return rc == 1 ? 0 : -1;
}

/**
 * Copy the first transactions of the file to the new one. After them copy only
 * the Raft state, so that the instance doesn't vote twice in the same term.
 */
static int
copy_xlog(const char *path, int64_t count, struct xlog *out)
{
	struct xlog_cursor cursor;
	if (xlog_cursor_open(&cursor, path) != 0)
		return -1;
	struct xrow_header row;
	int rc;
	while ((rc = xlog_cursor_next(&cursor, &row, false)) == 0) {
		if (count > 0 || row.type == IPROTO_RAFT) {
			xlog_tx_begin(out);
			if (xlog_write_row(out, &row) < 0 ||
			    (row.is_commit && xlog_tx_commit(out) < 0)) {
				rc = -1;
				break;
			}
		}
		if (row.is_commit)
			count--;
	}
	xlog_cursor_close(&cursor, false);
	return rc == 1 ? 0 : -1;
}

/** Path of the new journal file until it replaces the old one. */
static const char *
cut_xlog_path(const struct xdir *dir, const struct repair *r)
{
	return tt_sprintf("%s/%s/%020lld.xlog.cut", dir->dirname,
			  r->backup_name, (long long)r->cut_signature);
}

/** Create a new journal file from the one to cut and all the later ones. */
static int
prepare_cut_xlog(struct xdir *dir, const struct repair *r,
		 const struct journal_scan *scan)
{
	struct xlog_cursor cursor;
	if (xdir_open_cursor(dir, r->cut_signature, &cursor) != 0)
		return -1;
	struct xlog_meta meta = cursor.meta;
	xlog_cursor_close(&cursor, false);
	const char *path = cut_xlog_path(dir, r);
	/* It may be left from an interrupted attempt. */
	if ((unlink(path) != 0 && errno != ENOENT) ||
	    (unlink(tt_sprintf("%s%s", path, inprogress_suffix)) != 0 &&
	     errno != ENOENT)) {
		diag_set(SystemError, "failed to remove %s", path);
		return -1;
	}
	struct xlog xlog;
	if (xlog_create(&xlog, path, 0, &meta, &xlog_opts_default) != 0)
		return -1;
	int64_t count = scan->keep_count;
	struct vclock *v;
	vclockset_foreach(&dir->index, v) {
		if (vclock_sum(v) < r->cut_signature)
			continue;
		if (copy_xlog(xdir_format_filename(dir, vclock_sum(v)), count,
			      &xlog) != 0) {
			xlog_discard(&xlog);
			return -1;
		}
		count = 0;
	}
	if (xlog_materialize(&xlog) != 0) {
		xlog_discard(&xlog);
		return -1;
	}
	if (xlog_close(&xlog) != 0)
		return -1;
	return sync_backup(dir->dirname, r->backup_name);
}

/** Move the snapshot with its sort data. */
static int
move_snapshot(const char *snap_path, const char *backup_name)
{
	char path[PATH_MAX], sort_data[PATH_MAX];
	snprintf(path, sizeof(path), "%s", snap_path);
	snprintf(sort_data, sizeof(sort_data), "%s",
		 memtx_sort_data_filename(path));
	if (access(sort_data, F_OK) == 0 &&
	    move_file(sort_data, backup_name) != 0)
		return -1;
	return move_file(path, backup_name);
}

/**
 * Replace the old files with the cut journal. If it is interrupted, the next
 * call finishes the job.
 */
static int
replace_files(const struct repair *r)
{
	struct xdir snap_dir, xlog_dir;
	xdir_create(&snap_dir, cfg_gets("memtx_dir"), "SNAP", &r->uuid,
		    &xlog_opts_default);
	xdir_create(&xlog_dir, cfg_gets("wal_dir"), "XLOG", &r->uuid,
		    &xlog_opts_default);
	int rc = -1;
	struct vclock *v;
	if (xdir_scan(&snap_dir, true) != 0 || xdir_scan(&xlog_dir, true) != 0)
		goto out;
	vclockset_foreach(&snap_dir.index, v) {
		if (vclock_compare_ignore0(v, &r->boundary) > 0 &&
		    move_snapshot(xdir_format_filename(&snap_dir,
						       vclock_sum(v)),
				  r->backup_name) != 0)
			goto out;
	}
	if (r->cut_signature >= 0) {
		char path[PATH_MAX], cut[PATH_MAX], orig[PATH_MAX];
		snprintf(path, sizeof(path), "%s",
			 xdir_format_filename(&xlog_dir, r->cut_signature));
		snprintf(cut, sizeof(cut), "%s", cut_xlog_path(&xlog_dir, r));
		snprintf(orig, sizeof(orig), "%.*s",
			 (int)(strlen(cut) - strlen(".cut")), cut);
		vclockset_foreach(&xlog_dir.index, v) {
			if (vclock_sum(v) > r->cut_signature &&
			    move_file(xdir_format_filename(&xlog_dir,
							   vclock_sum(v)),
				      r->backup_name) != 0)
				goto out;
		}
		if (access(cut, F_OK) == 0 &&
		    ((link(path, orig) != 0 && errno != EEXIST) ||
		     rename(cut, path) != 0)) {
			diag_set(SystemError, "failed to replace %s", path);
			goto out;
		}
	}
	if (sync_backup(snap_dir.dirname, r->backup_name) != 0 ||
	    sync_backup(xlog_dir.dirname, r->backup_name) != 0)
		goto out;
	rc = 0;
out:
	xdir_destroy(&snap_dir);
	xdir_destroy(&xlog_dir);
	return rc;
}

static int
prepare_cut(struct repair *r)
{
	const char *quiver_dir = cfg_gets("quiver_dir");
	struct xdir vylog_dir, qvmeta_dir, snap_dir, xlog_dir;
	xdir_create(&vylog_dir, cfg_gets("vinyl_dir"), "VYLOG", &r->uuid,
		    &xlog_opts_default);
	xdir_create(&qvmeta_dir, quiver_dir != NULL ? quiver_dir : "", "QVMETA",
		    &r->uuid, &xlog_opts_default);
	xdir_create(&snap_dir, cfg_gets("memtx_dir"), "SNAP", &r->uuid,
		    &xlog_opts_default);
	xdir_create(&xlog_dir, cfg_gets("wal_dir"), "XLOG", &r->uuid,
		    &xlog_opts_default);

	int rc = -1;
	if (xdir_scan(&snap_dir, true) != 0 || xdir_scan(&xlog_dir, true) != 0)
		goto out;
	struct vclock *snap = NULL, *v;
	vclockset_foreach(&snap_dir.index, v) {
		if (vclock_compare_ignore0(v, &r->boundary) <= 0)
			snap = v;
	}
	struct journal_scan scan;
	memset(&scan, 0, sizeof(scan));
	r->cut_signature = -1;
	struct vclock *start = snap != NULL ? snap :
			       vclockset_last(&snap_dir.index);
	v = start != NULL ? vclockset_match(&xlog_dir.index, start) : NULL;
	bool has_gap = v != NULL && vclock_compare(v, start) > 0;
	for (; v != NULL; v = vclockset_next(&xlog_dir.index, v)) {
		if (scan_xlog(xdir_format_filename(&xlog_dir, vclock_sum(v)),
			      vclock_sum(v), r, &scan) != 0)
			goto out;
	}
	if (xdir_scan(&vylog_dir, false) != 0 ||
	    (quiver_dir != NULL && xdir_scan(&qvmeta_dir, false) != 0))
		goto out;
	if (!vclockset_empty(&vylog_dir.index) ||
	    !vclockset_empty(&qvmeta_dir.index)) {
		diag_set(XlogError, "the instance has %s data",
			 vclockset_empty(&vylog_dir.index) ? "quiver" :
			 "vinyl");
		goto out;
	}
	if (snap == NULL) {
		diag_set(XlogError, "all snapshots are too new");
		goto out;
	}
	if (has_gap) {
		diag_set(XlogError, "some xlogs before the cut are removed");
		goto out;
	}
	if (r->cut_signature >= 0 && prepare_cut_xlog(&xlog_dir, r, &scan) != 0)
		goto out;
	say_warn("cut the journal at vclock %s, dropped %lld transactions, the "
		 "old files are in %s", vclock_to_string(&r->boundary),
		 (long long)scan.dropped_count, r->backup_name);
	rc = 0;
out:
	xdir_destroy(&vylog_dir);
	xdir_destroy(&qvmeta_dir);
	xdir_destroy(&snap_dir);
	xdir_destroy(&xlog_dir);
	return rc;
}

/** Match files of the engines and directories of vinyl and quiver spaces. */
static int
is_data_file(const struct dirent *entry)
{
	const char *ext = entry->d_name + strspn(entry->d_name, "0123456789");
	return ext != entry->d_name &&
	       (*ext == '\0' || strcmp(ext, ".snap") == 0 ||
		strcmp(ext, ".sortdata") == 0 || strcmp(ext, ".xlog") == 0 ||
		strcmp(ext, ".vylog") == 0 || strcmp(ext, ".qvmeta") == 0);
}

static int
move_data(const char *dir, const char *backup_name)
{
	struct dirent **entries;
	int count = scandir(dir, &entries, is_data_file, NULL);
	if (count < 0) {
		if (errno == ENOENT)
			return 0;
		diag_set(SystemError, "failed to read %s", dir);
		return -1;
	}
	int rc = 0;
	for (int i = 0; i < count; i++) {
		if (rc == 0)
			rc = move_file(tt_sprintf("%s/%s", dir,
						  entries[i]->d_name),
				       backup_name);
		free(entries[i]);
	}
	free(entries);
	return rc != 0 ? -1 : sync_backup(dir, backup_name);
}

static int
do_repair(void)
{
	if (marker_load(&repair) != 0)
		return -1;
	if (repair.stage == REPAIR_SYNC)
		return 0;

	if (repair.stage == REPAIR_CUT) {
		if (prepare_cut(&repair) == 0) {
			repair.stage = REPAIR_REPLACE;
		} else {
			/* Don't give up the data because of a full disk. */
			struct error *e = diag_last_error(diag_get());
			if (type_assignable(&type_SystemError, e->type))
				return -1;
			diag_log();
			say_warn("can't cut the journal, the instance is going "
				 "to be rebootstrapped");
			repair.stage = REPAIR_REBOOTSTRAP;
		}
		if (marker_save(&repair) != 0)
			return -1;
	}
	if (repair.stage == REPAIR_REPLACE) {
		if (replace_files(&repair) != 0)
			return -1;
		repair.stage = REPAIR_SYNC;
		return marker_save(&repair);
	}
	/* Don't overwrite the backup if the join was interrupted. */
	set_backup_name(&repair);
	const char *backup_name = repair.backup_name;
	const char *quiver_dir = cfg_gets("quiver_dir");
	if (move_data(cfg_gets("memtx_dir"), backup_name) != 0 ||
	    move_data(cfg_gets("wal_dir"), backup_name) != 0 ||
	    move_data(cfg_gets("vinyl_dir"), backup_name) != 0 ||
	    (quiver_dir != NULL && move_data(quiver_dir, backup_name) != 0))
		return -1;
	return 0;
}

int
split_brain_repair(void)
{
	if (access(marker_path(), F_OK) != 0 && errno == ENOENT)
		return 0;
	const char *wal_dir = cfg_gets("wal_dir");
	int lock;
	if (path_lock(wal_dir, &lock) != 0)
		return -1;
	if (lock < 0) {
		diag_set(ClientError, ER_ALREADY_RUNNING, wal_dir);
		return -1;
	}
	int rc = do_repair();
	path_unlock(lock);
	return rc;
}

const struct tt_uuid *
split_brain_rebootstrap_uuid(void)
{
	return repair.stage == REPAIR_REBOOTSTRAP ? &repair.uuid : NULL;
}

void
split_brain_report_waiting(void)
{
	say_warn("waiting for a writable leader with the rows %s to "
		 "rebootstrap from, the old data is in .split-brain-backup-*; "
		 "to choose another leader, call box.ctl.resolve_split_brain(); "
		 "to cancel, stop the instance, restore the data and remove %s",
		 vclock_to_string(&repair.leader_vclock), marker_path());
}

int
split_brain_on_rebootstrap(void)
{
	repair.stage = REPAIR_SYNC;
	return marker_save(&repair);
}

bool
split_brain_is_pending(void)
{
	return repair.stage != REPAIR_NONE;
}

bool
split_brain_is_resolved_in(const struct vclock *vclock)
{
	return vclock_compare_ignore0(&repair.leader_vclock, vclock) <= 0;
}

int64_t
split_brain_last_lsn(void)
{
	return repair.last_lsn;
}

int
split_brain_finish(void)
{
	const char *path = marker_path();
	if (unlink(path) != 0) {
		diag_set(SystemError, "failed to remove %s", path);
		return -1;
	}
	repair.stage = REPAIR_NONE;
	say_info("the split-brain is resolved");
	/* The instance can be a leader again. */
	replicaset_on_health_change();
	return fsync_dir(cfg_gets("wal_dir"));
}
