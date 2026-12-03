/*-------------------------------------------------------------------------
 *
 * pbm_events.c
 *	  EXP-08-PBM-VALIDADE, T1: record of the inputs of the PBM and snapshots of
 *	  its state (test version only; nothing here is used unless the GUC
 *	  pbm_debug_events is on, and nothing here changes a decision of the PBM).
 *
 * Every public entry of the PBM that changes its state writes one line
 *
 *		E <seq> <kind> t=<clock readings> pid=<pid> <fields>
 *
 * to $PGDATA/pbm_events.txt after the state was changed.  <seq> is a global
 * counter, so the order of the lines is the order of the changes when one
 * client runs.  <clock readings> are the values of pbm_now_ns() the entry
 * used, in order: the replay program feeds them to the original code.  Every
 * pbm_debug_events_every events, the state of the PBM is written in a canonical
 * text form (sorted lines, floating point values as hexadecimal bits):
 *
 *		SNAP seq=<n> ...
 *		S ...   scans          G ...   block groups (scans, buffer chain)
 *		B ...   buffers        I ...   index scans    IR ... index scan maps
 *		X ...   global speeds
 *		ENDSNAP seq=<n> lines=<m>
 *
 * The same format is written by test_pbm_state from the structures of the
 * original code, and the two are compared.
 *
 * src/backend/storage/buffer/pbm_events.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "fmgr.h"
#include "storage/buf_internals.h"
#include "storage/pbm_internal.h"
#include "utils/fmgrprotos.h"
#include "utils/memutils.h"

#define PBM_EV_MAX_TIMES 16

static int	ev_fd = -1;
static bool ev_in = false;
static bool ev_cfg_written = false;
static bool ev_snap_pending = false;
static uint64 ev_times[PBM_EV_MAX_TIMES];
static int	ev_ntimes = 0;
static int	ev_times_lost = 0;

void
pbm_ev_begin(void)
{
	ev_ntimes = 0;
	ev_times_lost = 0;
}

void
pbm_ev_note_time(uint64 t)
{
	if (ev_ntimes < PBM_EV_MAX_TIMES)
		ev_times[ev_ntimes++] = t;
	else
		ev_times_lost++;
}

static void
ev_write_all(const char *data, Size len)
{
	while (len > 0)
	{
		ssize_t		w = write(ev_fd, data, len);

		if (w < 0)
		{
			if (errno == EINTR)
				continue;
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not write pbm_events.txt: %m")));
		}
		data += w;
		len -= (Size) w;
	}
}

static void ev_snapshot(bool quiet);

/*
 * The line is built in a malloc'ed buffer, not with palloc: the hooks of the
 * buffer manager can run inside a critical section, where memory must not be
 * allocated from a memory context.
 */
static char *ev_buf = NULL;
static size_t ev_cap = 0;

static void
ev_buf_reserve(size_t need)
{
	if (need > ev_cap)
	{
		size_t		ncap = ev_cap ? ev_cap : 4096;

		while (ncap < need)
			ncap *= 2;
		ev_buf = realloc(ev_buf, ncap);
		if (ev_buf == NULL)
			abort();
		ev_cap = ncap;
	}
}

void
pbm_ev_emit(const char *kind, const char *fmt,...)
{
	size_t		len = 0;
	uint64		seq;
	va_list		args;
	int			n;

	if (ev_in || pbm == NULL)
		return;
	ev_in = true;

	if (ev_fd < 0)
	{
		char		path[MAXPGPATH + 32];

		snprintf(path, sizeof(path), "%s/pbm_events.txt", DataDir);
		ev_fd = open(path, O_WRONLY | O_APPEND | O_CREAT, 0600);
		if (ev_fd < 0)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not open \"%s\": %m", path)));
	}

	ev_buf_reserve(4096);

	if (!ev_cfg_written)
	{
		len += snprintf(ev_buf + len, ev_cap - len, "CFG nbuf=%d use_freq=%d use_idx=%d nc=%d\n",
						NBuffers, pbm_evict_use_freq, pbm_evict_use_idx_scan,
						pbm_idx_scan_num_counts);
		ev_cfg_written = true;
	}

	seq = pg_atomic_add_fetch_u64(&pbm->ev_seq, 1);

	len += snprintf(ev_buf + len, ev_cap - len, "E %" PRIu64 " %s t=", seq, kind);
	if (ev_ntimes == 0)
		ev_buf[len++] = '-';
	for (int i = 0; i < ev_ntimes; i++)
		len += snprintf(ev_buf + len, ev_cap - len, "%s%" PRIu64, i ? "," : "", ev_times[i]);
	if (ev_times_lost > 0)
		len += snprintf(ev_buf + len, ev_cap - len, ",LOST%d", ev_times_lost);
	len += snprintf(ev_buf + len, ev_cap - len, " pid=%d ", MyProcPid);

	for (;;)
	{
		va_start(args, fmt);
		n = vsnprintf(ev_buf + len, ev_cap - len, fmt, args);
		va_end(args);
		if (n >= 0 && (size_t) n < ev_cap - len)
			break;
		ev_buf_reserve(len + (size_t) n + 2 + ev_cap);
	}
	len += n;
	ev_buf[len++] = '\n';

	ev_write_all(ev_buf, len);

	ev_ntimes = 0;
	ev_times_lost = 0;

	if (seq % (uint64) pbm_debug_events_every == 0)
		ev_snap_pending = true;

	/*
	 * Events from places that hold the buffer header lock or the buffer
	 * mapping lock, or that run in a critical section, must not take other
	 * locks or allocate memory: the snapshot waits for the next event.
	 */
	if (ev_snap_pending && CritSectionCount == 0 &&
		strcmp(kind, "EV") != 0 && strcmp(kind, "NB") != 0)
	{
		ev_snap_pending = false;
		ev_snapshot(false);
	}

	ev_in = false;
}

/*-------------------------------------------------------------------------
 * Snapshot
 *-------------------------------------------------------------------------
 */

typedef struct EvLines
{
	char	  **v;
	int			n;
	int			cap;
} EvLines;

static void
lines_add(EvLines *l, StringInfo s)
{
	if (l->n >= l->cap)
	{
		l->cap = l->cap ? l->cap * 2 : 1024;
		l->v = l->v ? repalloc(l->v, sizeof(char *) * l->cap) : palloc(sizeof(char *) * l->cap);
	}
	l->v[l->n++] = s->data;
	s->data = NULL;
}

static int
cmp_str(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

typedef struct EvTok
{
	uint64		id;
	uint32		bb;
} EvTok;

static int
cmp_tok(const void *a, const void *b)
{
	const EvTok *x = a;
	const EvTok *y = b;

	if (x->id != y->id)
		return x->id < y->id ? -1 : 1;
	if (x->bb != y->bb)
		return x->bb < y->bb ? -1 : 1;
	return 0;
}

static void
snap_idxscan_line(EvLines *l, PbmIdxScan *s)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfo(&b,
					 "I id=%" PRIu64 " rel=%u.%u.%u pr=%016" PRIx64 " pl=%016" PRIx64
					 " nb=%u apb=%016" PRIx64 " co=%016" PRIx64 " rt=%016" PRIx64 " rtpb=%016" PRIx64
					 " tc=%" PRIu64 " lc=%u ctl=%" PRIu64 " cb=%u mbpk=%u fbck=%u ctk=%" PRIu64
					 " td=%016" PRIx64 " es=%016" PRIx64 " lsut=%" PRIu64 " lsuc=%" PRIu64
					 " trd=%" PRIu64 " ls=%d lsid=%" PRIu64 " lsd=%" PRIu64,
					 s->id,
					 s->rel_entry->key.spcOid, s->rel_entry->key.dbOid, s->rel_entry->key.relNumber,
					 pbm_double_to_u64(s->plan_rows), pbm_double_to_u64(s->plan_loops),
					 s->nblocks, pbm_double_to_u64(s->accesses_per_block),
					 pbm_double_to_u64(s->correlation), pbm_double_to_u64(s->rel_tuples),
					 pbm_double_to_u64(s->rel_tuples_per_block),
					 pg_atomic_read_u64(&s->total_count), pg_atomic_read_u32(&s->loop_count),
					 pg_atomic_read_u64(&s->count_this_loop),
					 pg_atomic_read_u32(&s->cur_blk), pg_atomic_read_u32(&s->max_blk_prev_key),
					 pg_atomic_read_u32(&s->first_blk_cur_key), pg_atomic_read_u64(&s->count_this_key),
					 pg_atomic_read_u64(&s->tuple_density), pg_atomic_read_u64(&s->est_speed),
					 s->last_stats_update_t, s->last_stats_update_count,
					 pg_atomic_read_u64(&s->trailing_delay),
					 s->leading_scan != NULL, s->leading_scan_id, s->leading_scan_delay);
	if (pbm_idx_scan_num_counts > 0)
	{
		appendStringInfoString(&b, " c=");
		for (int i = 0; i < pbm_idx_scan_num_counts; i++)
			appendStringInfo(&b, "%s%u", i ? "," : "", (uint32) (pg_atomic_read_u32(&s->counts[i]) & 0xFFFF));
	}
	lines_add(l, &b);
}

static void
ev_snapshot(bool quiet)
{
	MemoryContext snapcxt;
	MemoryContext oldcxt;
	EvLines		l = {NULL, 0, 0};
	StringInfoData b;
	StringInfoData out;
	uint64		seqnow;
	HASH_SEQ_STATUS hs;
	void	   *ent;

	snapcxt = AllocSetContextCreate(CurrentMemoryContext, "pbm snapshot", ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(snapcxt);

	seqnow = pg_atomic_read_u64(&pbm->ev_seq);

	/* scans */
	LWLockAcquire(PbmScansLock, LW_SHARED);
	for (int i = 0; i < pbm_max_scans; i++)
	{
		PbmScan    *s = &pbm_scans[i];
		PbmScanStats st;

		if (s->id == 0)
			continue;
		st = pbm_scan_stats_read(s);
		initStringInfo(&b);
		appendStringInfo(&b, "S id=%" PRIu64 " rel=%u.%u.%u fork=%d start=%u nblocks=%u par=%d bs=%u sp=%08x",
						 s->id, s->rlocator.spcOid, s->rlocator.dbOid, s->rlocator.relNumber,
						 (int) s->fork, s->start_block, s->nblocks, s->is_parallel,
						 st.blocks_scanned, pbm_float_to_u32(st.est_speed));
		if (s->is_parallel)
			appendStringInfo(&b, " nw=%u nal=%" PRIu64 " cs=%u", s->nworkers,
							 pg_atomic_read_u64(&s->nalloced), s->chunk_size);
		lines_add(&l, &b);
	}
	initStringInfo(&b);
	appendStringInfo(&b, "X is=%08x iis=%08x",
					 pg_atomic_read_u32(&pbm->initial_est_speed),
					 pg_atomic_read_u32(&pbm->initial_est_idx_speed));
	lines_add(&l, &b);
	LWLockRelease(PbmScansLock);

	/* block groups */
	LWLockAcquire(PbmBlocksLock, LW_SHARED);
	hash_seq_init(&hs, pbm_bg_map);
	while ((ent = hash_seq_search(&hs)) != NULL)
	{
		PbmBgSegment *seg = (PbmBgSegment *) ent;

		for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
		{
			PbmBlockGroup *bg = &seg->groups[i];
			EvTok	   *tok = NULL;
			int			ntok = 0;
			int			cap = 0;
			int32		cur;
			int			nbuf = 0;
			slist_iter	it;

			slist_foreach(it, &bg->scans_list)
			{
				PbmScanListElem *e = slist_container(PbmScanListElem, snode, it.cur);

				if (ntok >= cap)
				{
					cap = cap ? cap * 2 : 4;
					tok = tok ? repalloc(tok, sizeof(EvTok) * cap) : palloc(sizeof(EvTok) * cap);
				}
				tok[ntok].id = e->scan->id;
				tok[ntok].bb = e->blocks_behind;
				ntok++;
			}
			if (ntok == 0 && bg->buffers_head == PBM_BG_END_OF_LIST)
				continue;
			if (ntok > 1)
				qsort(tok, ntok, sizeof(EvTok), cmp_tok);

			initStringInfo(&b);
			appendStringInfo(&b, "G %u.%u.%u.%d.%u scans=",
							 seg->key.rlocator.spcOid, seg->key.rlocator.dbOid,
							 seg->key.rlocator.relNumber, (int) seg->key.fork,
							 seg->key.seg * PBM_BG_SEG_SIZE + i);
			for (int k = 0; k < ntok; k++)
				appendStringInfo(&b, "%s%" PRIu64 ":%u", k ? "," : "", tok[k].id, tok[k].bb);
			appendStringInfoString(&b, " bufs=");
			for (cur = bg->buffers_head; cur != PBM_BG_END_OF_LIST && nbuf <= NBuffers;
				 cur = pbm_meta[cur].bg_next, nbuf++)
				appendStringInfo(&b, "%s%d", nbuf ? "," : "", cur);
			lines_add(&l, &b);
		}
	}
	LWLockRelease(PbmBlocksLock);

	/* index scans */
	if (pbm_idxrel_map != NULL)
	{
		LWLockAcquire(PbmIdxScansLock, LW_SHARED);
		hash_seq_init(&hs, pbm_idxrel_map);
		while ((ent = hash_seq_search(&hs)) != NULL)
		{
			PbmIdxRel  *r = (PbmIdxRel *) ent;
			int			n = 0;
			dlist_iter	it;

			LWLockAcquire(&r->lock, LW_SHARED);
			dlist_foreach(it, &r->dlist)
			{
				PbmIdxScan *s = dlist_container(PbmIdxScan, dlist, it.cur);

				snap_idxscan_line(&l, s);
				n++;
			}
			LWLockRelease(&r->lock);
			initStringInfo(&b);
			appendStringInfo(&b, "IR rel=%u.%u.%u n=%d", r->key.spcOid, r->key.dbOid, r->key.relNumber, n);
			lines_add(&l, &b);
		}
		LWLockRelease(PbmIdxScansLock);
	}

	/* buffers */
	for (int i = 0; i < NBuffers; i++)
	{
		PbmBufferMeta *m = &pbm_meta[i];
		BufferDesc *bd;
		RelFileLocator rl;

		if (m->bg == NULL)
			continue;
		bd = GetBufferDescriptor(i);
		rl = BufTagGetRelFileLocator(&bd->tag);
		initStringInfo(&b);
		appendStringInfo(&b,
						 "B id=%d tag=%u.%u.%u.%d.%u grp=%u ovf=%d is=%d n=%d avg=%016" PRIx64
						 " last=%" PRIu64 " tr=%" PRIu64,
						 i, rl.spcOid, rl.dbOid, rl.relNumber, (int) BufTagGetForkNum(&bd->tag),
						 bd->tag.blockNum, PBM_BLOCK_GROUP(bd->tag.blockNum),
						 m->bg == &pbm->overflow_group, m->iscan != NULL,
						 m->nrecent_accesses, pbm_double_to_u64(m->avg_recent_inter_access),
						 m->last_access, pg_atomic_read_u64(&m->trailing_idx_next_access));
		for (int k = 0; k < PBM_IDX_NUM_MARKERS; k++)
		{
			const PbmIdxMarker *mk = &m->idx_markers[k];

			if (mk->entry == NULL)
				appendStringInfo(&b, " m%d=-", k);
			else
				appendStringInfo(&b, " m%d=%u,%u,%u,%u,%" PRIu64, k, mk->scan_id, mk->scan_loop_num,
								 mk->idx_rel_id, (uint32) mk->tuple, mk->access_time);
		}
		lines_add(&l, &b);
	}

	if (l.n > 1)
		qsort(l.v, l.n, sizeof(char *), cmp_str);

	/* write it in one piece, under a lock (other backends may write events) */
	initStringInfo(&out);
	appendStringInfo(&out, "SNAP seq=%" PRIu64 " nbuf=%d q=%d\n", seqnow, NBuffers, quiet);
	for (int i = 0; i < l.n; i++)
	{
		appendStringInfoString(&out, l.v[i]);
		appendStringInfoChar(&out, '\n');
	}
	appendStringInfo(&out, "ENDSNAP seq=%" PRIu64 " lines=%d\n", seqnow, l.n);

	(void) flock(ev_fd, LOCK_EX);
	ev_write_all(out.data, out.len);
	(void) flock(ev_fd, LOCK_UN);

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(snapcxt);
}

void
pbm_ev_snapshot_now(void)
{
	if (ev_fd < 0 || ev_in || CritSectionCount > 0)
		return;
	ev_in = true;
	ev_snapshot(true);
	ev_in = false;
}

void
pbm_ev_snapshot_if_pending(void)
{
	if (ev_snap_pending && !ev_in && CritSectionCount == 0)
	{
		ev_in = true;
		ev_snap_pending = false;
		ev_snapshot(false);
		ev_in = false;
	}
}

/*
 * SQL function pbm_events_snapshot(): writes a snapshot of the state now
 * (when no other process works on the PBM: a point where the replay can
 * compare everything, also the state that depends on the order of the
 * participants of a parallel scan).  Returns the sequence number of the last
 * event.
 */
Datum
pbm_events_snapshot(PG_FUNCTION_ARGS)
{
	if (!pbm_enabled || !pbm_debug_events)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pbm_enabled and pbm_debug_events must be on")));

	/* make sure the file is open and the CFG line is written (an event of kind CHK) */
	pbm_ev_begin();
	pbm_ev_emit("CK", "snap=1");	/* the snapshot is written by the event, as the next event does */
	pbm_ev_snapshot_now();
	PG_RETURN_INT64((int64) pg_atomic_read_u64(&pbm->ev_seq));
}
