/*-------------------------------------------------------------------------
 *
 * test_pbm_replay.c
 *	  Replay test T7 of the PBM-sampling port (plan EXP-08-PBM-PORT, 9.1).
 *
 *	  Reads the trace written by the server with pbm_debug_trace = on (lines
 *	  "PBMTRACE ..." in the server log), rebuilds for each eviction decision the
 *	  state the port saw (samples, block groups with their scans, index scans,
 *	  access statistics, markers), and applies the code of the ORIGINAL
 *	  implementation (pbm_orig_est.c, pbm_orig_evict.c: copied unchanged from
 *	  postgres-pbm) to it.  The estimates (per scan, per index, frequency, next
 *	  access time) and the victim that the original computes must equal what
 *	  the port computed: integers exactly (all outputs are integers).
 *
 *	  This file is the type adapter: it converts the trace into the types of
 *	  the original and simulates the buffer layer that PBM_EvictPage() uses.
 *
 *	  Usage: test_pbm_replay [options] server.log [more logs...]
 *	    --num-samples=N   pbm_evict_num_samples of the traced server (default 10)
 *	    --lru=on|off      pbm_lru_if_not_requested (default on)
 *	    --use-freq=on|off pbm_evict_use_freq (default on)
 *	    --use-idx=on|off  pbm_evict_use_idx_scan (default on)
 *	    --max-age-s=S     pbm_bg_naest_max_age_s (default 10)
 *	    --min-decisions=N exit with failure if fewer decisions were compared
 *	    --show=N          print the first N mismatches (default 10)
 *	    --unit            unit test of the frequency and speed updates (pbm_unit.c); no log needed
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"

#include <ctype.h>
#include <string.h>

/* ---- settings of the original ---- */
int			pbm_evict_num_samples = 10;
int			pbm_evict_num_victims = 1;
unsigned long pbm_bg_naest_max_age_ns = 10UL * 1000000000UL;
bool		pbm_evict_whole_group = false;
bool		pbm_evict_use_freq = true;
bool		pbm_evict_use_idx_scan = true;
int			pbm_idx_scan_num_counts = 0;
bool		pbm_lru_if_not_requested = true;

/* ---- what the trace says ---- */
typedef struct TScan
{
	uint64		scan_id;
	uint32		behind;
	int			par;
	uint32		nblocks, start, nworkers, chunk;
	uint64		nalloced;
	uint32		scanned;
	double		speed;
	uint64		t;
} TScan;

typedef struct TIdx
{
	uint64		scan_id;
	uint32		nblocks;
	double		corr, rows, loops, apb, rtpb, speed, density;
	uint32		cur, maxprev, firstcur;
	uint64		cnt_loop, cnt_key, total, bucket;
	uint32		bucket_cnt;
} TIdx;

typedef struct TSample
{
	/* S line */
	uint64		now;
	int			buf;
	BufferTag	tag;
	int			n;
	double		avg;
	uint64		last, trailing, t_seq, t_idx, t_freq, next;
	int			rs, ri, nf, req;
	/* G / GE lines */
	int			g_cached, g_empty, g_trunc, g_n;
	uint64		inv_in, next_in, inv_out, next_out;
	TScan	   *scans;
	/* I / IE lines */
	int			i_trunc, i_n;
	TIdx	   *idx;
} TSample;

#define MAX_EV 64

typedef struct TDecision
{
	int			ns, cap;
	TSample    *s;
	int			nev;
	int			ev[MAX_EV];		/* buffers of "F" lines, in order */
	int			batch;			/* K or P lines seen */
	int			v_buf;
	char		reason[24];
	int			has_v;
} TDecision;

/* ---- parsing ---- */
#define MAXTOK 64
typedef struct Tokens
{
	char	   *kind;
	int			n;
	char	   *key[MAXTOK];
	char	   *val[MAXTOK];
} Tokens;

static const char *
tget(const Tokens *t, const char *k)
{
	for (int i = 0; i < t->n; i++)
		if (strcmp(t->key[i], k) == 0)
			return t->val[i];
	return NULL;
}

static uint64
tu(const Tokens *t, const char *k)
{
	const char *v = tget(t, k);

	if (v == NULL)
	{
		fprintf(stderr, "missing field %s in a %s line\n", k, t->kind);
		exit(2);
	}
	return strtoull(v, NULL, 10);
}

static double
td(const Tokens *t, const char *k)
{
	const char *v = tget(t, k);

	if (v == NULL)
	{
		fprintf(stderr, "missing field %s in a %s line\n", k, t->kind);
		exit(2);
	}
	return strtod(v, NULL);
}

/* split "PBMTRACE <kind> k=v k=v ..." in place; false if the line is not a trace line */
static bool
tokenize(char *line, Tokens *t)
{
	char	   *p = strstr(line, "PBMTRACE ");
	char	   *save;
	char	   *tok;

	if (p == NULL)
		return false;
	p += strlen("PBMTRACE ");
	t->n = 0;
	t->kind = strtok_r(p, " \t\r\n", &save);
	if (t->kind == NULL)
		return false;
	while ((tok = strtok_r(NULL, " \t\r\n", &save)) != NULL && t->n < MAXTOK)
	{
		char	   *eq = strchr(tok, '=');

		if (eq == NULL)
			continue;			/* e.g. "at character 18" of the server log */
		*eq = '\0';
		t->key[t->n] = tok;
		t->val[t->n] = eq + 1;
		t->n++;
	}
	return true;
}

static void
parse_tag(const char *s, BufferTag *tag)
{
	unsigned	a, b, c, d, e;

	if (sscanf(s, "%u/%u/%u/%u/%u", &a, &b, &c, &d, &e) != 5)
	{
		fprintf(stderr, "bad tag %s\n", s);
		exit(2);
	}
	tag->rnode.spcNode = a;
	tag->rnode.dbNode = b;
	tag->rnode.relNode = c;
	tag->forkNum = d;
	tag->blockNum = e;
}

/* ---- replay state: the buffer layer simulated for PBM_EvictPage() ---- */
typedef struct Draw
{
	BufferDesc	desc;
	PbmBufferDescStats stats;
	BlockGroupData bg;
	IndexScanHashEntry ih;
	int			calls;			/* LockBufHdr() calls on this draw */
	/* results recorded by the hooks */
	int			done;
	uint64		r_seq, r_idx, r_freq, r_last, r_next;
	int			rq_seq, rq_idx, r_nf;
	int			r_next_set;
	const TSample *ts;
} Draw;

static Draw *draws = NULL;
static int	ndraws = 0;
static int	cur_draw = -1;
static int	overrun = 0;
static const TDecision *cur_dec = NULL;
static int	ev_next = 0;
static int	heap_seen = 0;
static int	heap_order[PBM_EVICT_MAX_SAMPLES + 2];	/* draw index of the k-th recorded sample */

int64
replay_random(void)
{
	cur_draw++;
	if (cur_draw >= ndraws)
	{
		overrun = 1;
		cur_draw = ndraws - 1;
	}
	return draws[cur_draw].desc.buf_id;
}

BufferDesc *
replay_get_buffer_descriptor(int64 id)
{
	(void) id;
	return &draws[cur_draw].desc;
}

uint32
replay_lock_buf_hdr(BufferDesc *buf)
{
	Draw	   *d = (Draw *) buf;	/* desc is the first member */

	d->calls++;
	if (d->calls == 1)
		return 0;				/* the draw itself: an unpinned buffer */

	/* a later check (early use of an unrequested sample, or the final loop) */
	if (ev_next < cur_dec->nev && cur_dec->ev[ev_next] == buf->buf_id)
	{
		ev_next++;
		return 1;				/* pinned or reused: the check fails */
	}
	return 0;
}

uint64
replay_now(void)
{
	return draws[cur_draw].ts->now;
}

PbmBufferDescStats *
get_buffer_stats(const BufferDesc *const buf)
{
	return &((Draw *) buf)->stats;
}

void
StrategyFreeBuffer(BufferDesc *buf)
{
	(void) buf;
}

unsigned long
replay_hook_bg(BlockGroupData *const bgdata, bool *requestedPtr, unsigned long now)
{
	Draw	   *d = &draws[cur_draw];
	unsigned long r = BlockGroupTimeToNextConsumption(bgdata, requestedPtr, now);

	d->r_seq = r;
	d->rq_seq = *requestedPtr;
	d->done |= 1;
	return r;
}

unsigned long
replay_hook_idx(IndexScanHashEntry *const stats, bool *requested, const BlockNumber blk)
{
	Draw	   *d = &draws[cur_draw];
	unsigned long r = BlockTimeToNextIndexAccess(stats, requested, blk);

	d->r_idx = r;
	d->rq_idx = *requested;
	d->done |= 2;
	return r;
}

uint64
replay_hook_freq(PbmBufferDescStats *stats, uint64 now, int *n_accesses, uint64 *last_access)
{
	Draw	   *d = &draws[cur_draw];
	uint64		r = est_inter_access_time(stats, now, n_accesses, last_access);

	d->r_freq = r;
	d->r_nf = *n_accesses;
	d->r_last = *last_access;
	d->done |= 4;
	return r;
}

void
replay_record_sample(int buf_id, uint64 next_access_time, uint64 last_access)
{
	/* the k-th sample that reaches the heap */
	int			k = heap_seen++;

	if (k < PBM_EVICT_MAX_SAMPLES && heap_order[k] >= 0)
	{
		Draw	   *d = &draws[heap_order[k]];

		(void) buf_id;
		d->r_next = next_access_time;
		d->r_next_set = 1;
		(void) last_access;
	}
}

/* ---- comparison ---- */
static long n_lines = 0, n_decisions = 0, n_compared = 0, n_samples = 0;
static long n_empty_pops = 0, n_empty_discards = 0;
static long n_skip_nosamples = 0, n_skip_batch = 0, n_skip_trunc = 0, n_skip_chunk = 0, n_skip_nov = 0;
static long n_bad_decisions = 0, n_bad_est = 0, n_bad_victim = 0, n_bad_flow = 0;
static long c_seq_req = 0, c_idx_req = 0, c_freq = 0, c_trailing = 0, c_cached = 0, c_par = 0;
static long c_reason[5] = {0, 0, 0, 0, 0};
static int	show_max = 10, shown = 0;

#define MISMATCH(...) \
	do { \
		bad++; \
		if (shown < show_max) { fprintf(stderr, "MISMATCH decision %ld: ", n_decisions); fprintf(stderr, __VA_ARGS__); fputc('\n', stderr); } \
	} while (0)

static void
free_decision_arrays(TDecision *d)
{
	for (int i = 0; i < d->ns; i++)
	{
		free(d->s[i].scans);
		free(d->s[i].idx);
	}
	d->ns = 0;
	d->nev = 0;
	d->batch = 0;
	d->has_v = 0;
}

static void
build_draw(Draw *d, const TSample *s, int buf_id, bool invalid)
{
	memset(d, 0, sizeof(*d));
	d->ts = s;
	d->desc.buf_id = buf_id;
	d->desc.tag = s->tag;
	d->desc.freeNext = FREENEXT_NOT_IN_LIST;
	d->desc.pbm_bgroup_next = -1;
	d->desc.pbm_bgroup_prev = -1;
	d->bg.buffers_head = -1;
	slist_init(&d->bg.scans_list);
	dlist_init(&d->ih.dlist);

	if (invalid)
	{
		d->stats.pbm_bg = NULL;
		return;
	}

	d->bg.est_next_access = s->next_in;
	d->bg.est_invalid_at = s->inv_in;
	for (int i = 0; i < s->g_n; i++)
	{
		const TScan *t = &s->scans[i];
		ScanHashEntry *se = calloc(1, sizeof(ScanHashEntry));
		BlockGroupScanListElem *el = calloc(1, sizeof(BlockGroupScanListElem));

		se->id = t->scan_id;
		se->data.pbscan = t->par ? (struct ParallelBlockTableScanDescData *) 1 : NULL;
		se->data.nblocks = t->nblocks;
		se->data.startBlock = t->start;
		se->data.stats.blocks_scanned = t->scanned;
		se->data.stats.est_speed = (float) t->speed;
		se->data.pseq.nworkers = t->nworkers;
		se->data.pseq.nalloced = t->nalloced;
		se->data.pseq.chunk_size = t->chunk;
		el->scan_id = t->scan_id;
		el->scan_entry = se;
		el->blocks_behind = t->behind;
		slist_push_head(&d->bg.scans_list, &el->slist);
	}
	/* push_head reversed the order: put it back as in the trace */
	{
		slist_head	tmp;

		slist_init(&tmp);
		while (!slist_is_empty(&d->bg.scans_list))
		{
			slist_node *n = slist_pop_head_node(&d->bg.scans_list);

			slist_push_head(&tmp, n);
		}
		d->bg.scans_list = tmp;
	}
	for (int i = 0; i < s->i_n; i++)
	{
		const TIdx *t = &s->idx[i];
		IndexScanStatsEntry *e = calloc(1, sizeof(IndexScanStatsEntry) + 16);

		e->id = t->scan_id;
		e->plan_rows = t->rows;
		e->plan_loops = t->loops;
		e->nblocks = t->nblocks;
		e->accesses_per_block = t->apb;
		e->correlation = t->corr;
		e->rel_tuples_per_block = t->rtpb;
		e->cur_blk = t->cur;
		e->max_blk_prev_key = t->maxprev;
		e->first_blk_cur_key = t->firstcur;
		e->count_this_loop = t->cnt_loop;
		e->count_this_key = t->cnt_key;
		e->tuple_density = t->density;
		e->total_count = t->total;
		e->est_speed = t->speed;
		dlist_push_tail(&d->ih.dlist, &e->dlist);
	}
	d->stats.pbm_bg = &d->bg;
	d->stats.pbm_iscan_stats = &d->ih;
	d->stats.trailing_idx_next_access = s->trailing;
	d->stats.nrecent_accesses = s->n;
	d->stats.avg_recent_inter_access = s->avg;
	d->stats.last_access = s->last;
}

static void
free_draws(void)
{
	for (int i = 0; i < ndraws; i++)
	{
		slist_mutable_iter it;
		dlist_mutable_iter di;

		slist_foreach_modify(it, &draws[i].bg.scans_list)
		{
			BlockGroupScanListElem *el = slist_container(BlockGroupScanListElem, slist, it.cur);

			free(el->scan_entry);
			free(el);
		}
		dlist_foreach_modify(di, &draws[i].ih.dlist)
			free(dlist_container(IndexScanStatsEntry, dlist, di.cur));
	}
	free(draws);
	draws = NULL;
	ndraws = 0;
}

/* replay one decision and compare */
static void
replay_decision(TDecision *dec)
{
	int			bad = 0;
	bool		invalid_end;
	uint32		st = 0;
	BufferDesc *res;
	int			nkept = 0;

	n_decisions++;

	if (!dec->has_v)
	{
		n_skip_nov++;
		return;
	}
	if (dec->batch)
	{
		n_skip_batch++;
		return;
	}
	invalid_end = (strcmp(dec->reason, "invalid") == 0);
	if (dec->ns == 0 && !invalid_end)
	{
		n_skip_nosamples++;		/* one sample or random victim: no estimates */
		return;
	}
	for (int i = 0; i < dec->ns; i++)
	{
		const TSample *s = &dec->s[i];

		if (s->g_trunc || s->i_trunc)
		{
			n_skip_trunc++;
			return;
		}
		/* the original divides by zero here (the chunk size is not known yet in the port) */
		if (!s->g_cached && s->g_n > 0)
			for (int k = 0; k < s->g_n; k++)
				if (s->scans[k].par && s->scans[k].chunk == 0 &&
					((uint64) s->scans[k].behind << PBM_BLOCK_GROUP_SHIFT) < s->scans[k].nalloced)
				{
					n_skip_chunk++;
					return;
				}
	}

	/* one draw per sample (+ the invalid buffer that ends the decision) */
	ndraws = dec->ns + (invalid_end ? 1 : 0);
	draws = calloc(ndraws, sizeof(Draw));
	for (int i = 0; i < dec->ns; i++)
		build_draw(&draws[i], &dec->s[i], dec->s[i].buf, false);
	if (invalid_end)
	{
		static TSample inv;

		memset(&inv, 0, sizeof(inv));
		build_draw(&draws[dec->ns], &inv, dec->v_buf, true);
	}

	/* which samples reach the heap */
	for (int i = 0; i < PBM_EVICT_MAX_SAMPLES + 2; i++)
		heap_order[i] = -1;
	for (int i = 0; i < dec->ns; i++)
		if (pbm_lru_if_not_requested || dec->s[i].req)
		{
			if (nkept < PBM_EVICT_MAX_SAMPLES)
				heap_order[nkept] = i;
			nkept++;
		}

	cur_dec = dec;
	cur_draw = -1;
	overrun = 0;
	ev_next = 0;
	heap_seen = 0;
	res = PBM_EvictPage(&st);

	if (overrun)
	{
		bad++;
		n_bad_flow++;
		if (shown < show_max)
			fprintf(stderr, "MISMATCH decision %ld: the original wanted more samples than the trace has\n", n_decisions);
	}
	else if (cur_draw != ndraws - 1 && res != NULL)
	{
		/* the original stopped before using every draw */
		bad++;
		n_bad_flow++;
		if (shown < show_max)
			fprintf(stderr, "MISMATCH decision %ld: the original used %d of %d samples\n", n_decisions, cur_draw + 1, ndraws);
	}

	/* estimates of each sample */
	for (int i = 0; i < dec->ns && i <= cur_draw; i++)
	{
		const TSample *s = &dec->s[i];
		const Draw *d = &draws[i];
		int			bad0 = bad;

		n_samples++;
		if (d->done != 7)
			continue;			/* the original stopped before (early return) */
		if (d->r_seq != s->t_seq || d->rq_seq != s->rs)
			MISMATCH("buf %d: t_seq original %lu (req %d) port %lu (req %d)", s->buf, d->r_seq, d->rq_seq, s->t_seq, s->rs);
		if (d->r_idx != s->t_idx || d->rq_idx != s->ri)
			MISMATCH("buf %d: t_idx original %lu (req %d) port %lu (req %d)", s->buf, d->r_idx, d->rq_idx, s->t_idx, s->ri);
		if (d->r_freq != s->t_freq || d->r_nf != s->nf || d->r_last != s->last)
			MISMATCH("buf %d: freq original %lu n=%d last=%lu port %lu n=%d last=%lu", s->buf, d->r_freq, d->r_nf, d->r_last, s->t_freq, s->nf, s->last);
		if (d->r_next_set && d->r_next != s->next)
			MISMATCH("buf %d: next access original %lu port %lu", s->buf, d->r_next, s->next);
		/* the group cache written by the original */
		if (!s->g_cached && !s->g_empty && s->g_n > 0)
		{
			if (d->bg.est_next_access != s->next_out || d->bg.est_invalid_at != s->inv_out)
				MISMATCH("buf %d: block group cache original (%lu, %lu) port (%lu, %lu)", s->buf,
						 (unsigned long) d->bg.est_next_access, (unsigned long) d->bg.est_invalid_at,
						 (unsigned long) s->next_out, (unsigned long) s->inv_out);
		}
		if (bad > bad0)
			n_bad_est++;

		/* coverage */
		if (s->rs)
			c_seq_req++;
		if (s->ri)
			c_idx_req++;
		if (s->nf > 1)
			c_freq++;
		if (s->trailing > s->now && s->trailing != UINT64_MAX)
			c_trailing++;
		if (s->g_cached)
			c_cached++;
		if (s->g_n > 0)
			for (int k = 0; k < s->g_n; k++)
				if (s->scans[k].par)
				{
					c_par++;
					break;
				}
	}

	/* the victim */
	if (strcmp(dec->reason, "random") == 0)
	{
		if (res != NULL)
			MISMATCH("the original picked buffer %d, the port fell back to a random buffer", res->buf_id);
	}
	else if (res == NULL)
		MISMATCH("the original found no victim, the port took buffer %d (%s)", dec->v_buf, dec->reason);
	else if (res->buf_id != dec->v_buf)
	{
		bad++;
		n_bad_victim++;
		if (shown < show_max)
			fprintf(stderr, "MISMATCH decision %ld: victim original %d port %d (%s)\n", n_decisions, res->buf_id, dec->v_buf, dec->reason);
	}
	if (strcmp(dec->reason, "best") == 0)
		c_reason[0]++;
	else if (strcmp(dec->reason, "not_requested") == 0)
		c_reason[1]++;
	else if (strcmp(dec->reason, "invalid") == 0)
		c_reason[2]++;
	else
		c_reason[3]++;

	n_compared++;
	if (bad > 0)
	{
		n_bad_decisions++;
		if (shown < show_max)
			shown++;
	}

	free_draws();
}

/* ---- reading the trace ---- */
typedef struct PidState
{
	int			pid;
	TDecision	dec;
	TSample		pend;			/* G/GE/I/IE lines waiting for their S line */
	int			pend_ge_cap, pend_ie_cap;
	int			in_use;
} PidState;

#define MAXPID 4096
static PidState pids[MAXPID];
static int	npids = 0;

static PidState *
get_pid(int pid)
{
	for (int i = 0; i < npids; i++)
		if (pids[i].pid == pid)
			return &pids[i];
	if (npids >= MAXPID)
	{
		fprintf(stderr, "too many backends in the trace\n");
		exit(2);
	}
	memset(&pids[npids], 0, sizeof(PidState));
	pids[npids].pid = pid;
	return &pids[npids++];
}

static void
handle_line(const Tokens *t)
{
	PidState   *ps = get_pid((int) tu(t, "pid"));
	TSample    *p = &ps->pend;
	const char *k = t->kind;

	if (strcmp(k, "GE") == 0)
	{
		TScan	   *e;

		if (p->g_n >= ps->pend_ge_cap)
		{
			ps->pend_ge_cap = ps->pend_ge_cap ? ps->pend_ge_cap * 2 : 8;
			p->scans = realloc(p->scans, ps->pend_ge_cap * sizeof(TScan));
		}
		e = &p->scans[p->g_n++];
		e->scan_id = tu(t, "scan");
		e->behind = (uint32) tu(t, "behind");
		e->par = (int) tu(t, "par");
		e->nblocks = (uint32) tu(t, "nblocks");
		e->start = (uint32) tu(t, "start");
		e->nworkers = (uint32) tu(t, "nworkers");
		e->chunk = (uint32) tu(t, "chunk");
		e->nalloced = tu(t, "nalloced");
		e->scanned = (uint32) tu(t, "scanned");
		e->speed = td(t, "speed");
		e->t = tu(t, "t");
	}
	else if (strcmp(k, "IE") == 0)
	{
		TIdx	   *e;

		if (p->i_n >= ps->pend_ie_cap)
		{
			ps->pend_ie_cap = ps->pend_ie_cap ? ps->pend_ie_cap * 2 : 4;
			p->idx = realloc(p->idx, ps->pend_ie_cap * sizeof(TIdx));
		}
		e = &p->idx[p->i_n++];
		e->scan_id = tu(t, "scan");
		e->nblocks = (uint32) tu(t, "nblocks");
		e->corr = td(t, "corr");
		e->rows = td(t, "rows");
		e->loops = td(t, "loops");
		e->apb = td(t, "apb");
		e->rtpb = td(t, "rtpb");
		e->speed = td(t, "speed");
		e->cur = (uint32) tu(t, "cur");
		e->maxprev = (uint32) tu(t, "maxprev");
		e->firstcur = (uint32) tu(t, "firstcur");
		e->cnt_loop = tu(t, "cnt_loop");
		e->cnt_key = tu(t, "cnt_key");
		e->density = td(t, "density");
		e->total = tu(t, "total");
		e->bucket = tu(t, "bucket");
		e->bucket_cnt = (uint32) tu(t, "bucket_cnt");
	}
	else if (strcmp(k, "S") == 0)
	{
		TDecision  *d = &ps->dec;
		TSample    *s;

		if (d->ns >= d->cap)
		{
			d->cap = d->cap ? d->cap * 2 : 16;
			d->s = realloc(d->s, d->cap * sizeof(TSample));
		}
		s = &d->s[d->ns++];
		*s = *p;				/* takes the arrays collected from the GE and IE lines */
		memset(p, 0, sizeof(*p));
		ps->pend_ge_cap = ps->pend_ie_cap = 0;
		s->now = tu(t, "now");
		s->buf = (int) tu(t, "buf");
		parse_tag(tget(t, "tag"), &s->tag);
		s->n = (int) tu(t, "n");
		s->avg = td(t, "avg");
		s->last = tu(t, "last");
		s->trailing = tu(t, "trailing");
		s->t_seq = tu(t, "t_seq");
		s->rs = (int) tu(t, "rs");
		s->t_idx = tu(t, "t_idx");
		s->ri = (int) tu(t, "ri");
		s->t_freq = tu(t, "t_freq");
		s->nf = (int) tu(t, "nf");
		s->next = tu(t, "next");
		s->req = (int) tu(t, "req");
		s->g_cached = (int) tu(t, "g_cached");
		s->g_empty = (int) tu(t, "g_empty");
		s->g_trunc = (int) tu(t, "g_trunc");
		s->inv_in = tu(t, "inv_in");
		s->next_in = tu(t, "next_in");
		s->inv_out = tu(t, "inv_out");
		s->next_out = tu(t, "next_out");
		s->i_trunc = (int) tu(t, "i_trunc");
		if (s->g_n != (int) tu(t, "g_n") || s->i_n != (int) tu(t, "i_n"))
			s->g_trunc = 1;		/* lines lost (log truncated): do not replay */
	}
	else if (strcmp(k, "F") == 0)
	{
		if (ps->dec.nev < MAX_EV)
			ps->dec.ev[ps->dec.nev++] = (int) tu(t, "buf");
	}
	else if (strcmp(k, "E") == 0)
	{
		/* buffer from the stack of empty buffers: not a sampling decision, ignored */
		const char *r = tget(t, "result");

		if (r != NULL && strcmp(r, "ok") == 0)
			n_empty_pops++;
		else
			n_empty_discards++;
	}
	else if (strcmp(k, "K") == 0 || strcmp(k, "P") == 0)
		ps->dec.batch = 1;
	else if (strcmp(k, "V") == 0)
	{
		const char *r = tget(t, "reason");

		ps->dec.v_buf = (int) tu(t, "buf");
		snprintf(ps->dec.reason, sizeof(ps->dec.reason), "%s", r ? r : "");
		ps->dec.has_v = 1;
		replay_decision(&ps->dec);
		free_decision_arrays(&ps->dec);
	}
}

static bool
onoff(const char *v)
{
	return strcmp(v, "on") == 0 || strcmp(v, "true") == 0 || strcmp(v, "1") == 0;
}

extern int	pbm_unit_test(void);

int
main(int argc, char **argv)
{
	long		min_decisions = 0;
	char	   *line = NULL;
	size_t		cap = 0;
	int			nfiles = 0;

	for (int i = 1; i < argc; i++)
	{
		if (strcmp(argv[i], "--unit") == 0)
			return pbm_unit_test();
	}

	for (int i = 1; i < argc; i++)
	{
		const char *a = argv[i];

		if (strncmp(a, "--num-samples=", 14) == 0)
			pbm_evict_num_samples = atoi(a + 14);
		else if (strncmp(a, "--lru=", 6) == 0)
			pbm_lru_if_not_requested = onoff(a + 6);
		else if (strncmp(a, "--use-freq=", 11) == 0)
			pbm_evict_use_freq = onoff(a + 11);
		else if (strncmp(a, "--use-idx=", 10) == 0)
			pbm_evict_use_idx_scan = onoff(a + 10);
		else if (strncmp(a, "--max-age-s=", 12) == 0)
			pbm_bg_naest_max_age_ns = (unsigned long) (atof(a + 12) * 1e9);
		else if (strncmp(a, "--min-decisions=", 16) == 0)
			min_decisions = atol(a + 16);
		else if (strncmp(a, "--show=", 7) == 0)
			show_max = atoi(a + 7);
		else if (a[0] == '-')
		{
			fprintf(stderr, "unknown option %s\n", a);
			return 2;
		}
	}

	for (int i = 1; i < argc; i++)
	{
		FILE	   *f;
		ssize_t		len;

		if (argv[i][0] == '-')
			continue;
		f = fopen(argv[i], "r");
		if (f == NULL)
		{
			fprintf(stderr, "cannot open %s\n", argv[i]);
			return 2;
		}
		nfiles++;
		while ((len = getline(&line, &cap, f)) >= 0)
		{
			Tokens		t;

			n_lines++;
			if (strstr(line, "PBMTRACE ") == NULL)
				continue;
			if (!tokenize(line, &t))
				continue;
			if (strcmp(t.kind, "REG") == 0 || strcmp(t.kind, "UNREG") == 0 ||
				strcmp(t.kind, "IREG") == 0 || strcmp(t.kind, "IUNREG") == 0 ||
				strcmp(t.kind, "TRAIL") == 0)
				continue;
			handle_line(&t);
		}
		fclose(f);
	}
	if (nfiles == 0)
	{
		fprintf(stderr, "usage: test_pbm_replay [options] server.log...\n");
		return 2;
	}

	printf("decisions in the trace:            %ld\n", n_decisions);
	printf("  skipped, no samples (N=1/random): %ld\n", n_skip_nosamples);
	printf("  skipped, batch/stack (T6):        %ld\n", n_skip_batch);
	printf("  skipped, truncated trace:         %ld\n", n_skip_trunc);
	printf("  skipped, chunk size unknown:      %ld\n", n_skip_chunk);
	printf("  skipped, incomplete:              %ld\n", n_skip_nov);
	printf("  ignored, from the empty stack:    %ld (discarded entries %ld)\n", n_empty_pops, n_empty_discards);
	printf("decisions replayed and compared:   %ld\n", n_compared);
	printf("  victims: best %ld, not_requested %ld, invalid %ld, random %ld\n",
		   c_reason[0], c_reason[1], c_reason[2], c_reason[3]);
	printf("samples replayed:                  %ld (seq-requested %ld, idx-requested %ld, freq %ld, trailing %ld, cached group %ld, parallel scan %ld)\n",
		   n_samples, c_seq_req, c_idx_req, c_freq, c_trailing, c_cached, c_par);
	printf("decisions with a difference:       %ld (victim %ld, estimates %ld, flow %ld)\n",
		   n_bad_decisions, n_bad_victim, n_bad_est, n_bad_flow);
	if (n_compared > 0)
		printf("equal: %.4f%%\n", 100.0 * (double) (n_compared - n_bad_decisions) / (double) n_compared);

	if (n_bad_decisions > 0)
		return 1;
	if (n_compared < min_decisions)
	{
		fprintf(stderr, "fewer decisions compared (%ld) than required (%ld)\n", n_compared, min_decisions);
		return 3;
	}
	return 0;
}
