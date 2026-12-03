/*-------------------------------------------------------------------------
 *
 * test_pbm_state.c
 *	  EXP-08-PBM-VALIDADE, T1: replay of the events recorded by the port of the
 *	  PBM-sampling policy (pbm_debug_events, $PGDATA/pbm_events.txt) on the
 *	  ORIGINAL code, and comparison of the state of the two.
 *
 * Unlike test_pbm_replay (which feeds the original estimators with the inputs
 * of the port), this program runs the whole original pbm.c (postgres-pbm,
 * branch pbm_part4, PostgreSQL 14.3, copied by reference, NOT modified) with
 * the original headers: the original registers, reports and unregisters the
 * scans and tracks the buffers from the same sequence of events, with the same
 * clock readings.  Every time the port wrote a snapshot of its state (every
 * pbm_debug_events_every events), the program writes the state of the original
 * in the same canonical form, and compares the two line by line.
 *
 * This file is compiled against the headers of the original tree (PostgreSQL
 * 14.3 plus the PBM changes), not against the headers of PostgreSQL 19: see
 * build_state.sh.  It only supplies what the original takes from the rest of
 * PostgreSQL: shared memory and hash tables (plain C), locks (no-ops, one
 * process), the clock (the time of the event), the table scan descriptors the
 * PBM functions read, and the bitmap iterator.
 *
 * Differences that are intended in the port (A1: E1, C7, ...) are not hidden:
 * the entries that the original leaves behind are counted and reported, and
 * only those that are explained by a recorded cause are not compared.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <ctype.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "access/heapam.h"
#include "access/parallel.h"
#include "access/relscan.h"
#include "lib/stringinfo.h"
#include "nodes/execnodes.h"
#include "nodes/tidbitmap.h"
#include "storage/buf_internals.h"
#include "storage/pbm.h"
#include "storage/pbm/pbm_internal.h"
#include "utils/hsearch.h"
#include "utils/rel.h"

/* the port.h of PostgreSQL redirects these to its own versions, which are not linked here */
#undef vsnprintf
#undef snprintf
#undef vsprintf
#undef sprintf
#undef vfprintf
#undef fprintf
#undef vprintf
#undef printf
#undef qsort
#undef strerror

/*-------------------------------------------------------------------------
 * What the original takes from the rest of the server
 *-------------------------------------------------------------------------
 */

int			NBuffers = 0;
BufferDescPadded *BufferDescriptors = NULL;
LWLockPadded *MainLWLockArray = NULL;

/* ---- memory ---- */
void *
palloc(Size size)
{
	void	   *p = calloc(1, size ? size : 1);

	if (p == NULL)
		abort();
	return p;
}

void
pfree(void *p)
{
	/* nothing is freed: the original may read an entry after it was removed */
	(void) p;
}

void *
ShmemAlloc(Size size)
{
	return palloc(size);
}

typedef struct NamedStruct
{
	char		name[64];
	void	   *p;
	struct NamedStruct *next;
} NamedStruct;
static NamedStruct *named = NULL;

void *
ShmemInitStruct(const char *name, Size size, bool *foundPtr)
{
	NamedStruct *n;

	for (n = named; n; n = n->next)
		if (strcmp(n->name, name) == 0)
		{
			*foundPtr = true;
			return n->p;
		}
	n = calloc(1, sizeof(*n));
	snprintf(n->name, sizeof(n->name), "%s", name);
	n->p = palloc(size);
	n->next = named;
	named = n;
	*foundPtr = false;
	return n->p;
}

Size
add_size(Size s1, Size s2)
{
	return s1 + s2;
}

/* ---- hash tables (the semantics of HASH_FIND / HASH_ENTER / HASH_REMOVE) ---- */
typedef struct HNode
{
	struct HNode *bnext;		/* bucket chain */
	struct HNode *inext;		/* insertion order */
	struct HNode *iprev;
	uint32		hash;
	bool		removed;
	char	   *data;
} HNode;

#define H_NBUCKETS 8192
struct HTAB
{
	Size		keysize;
	Size		entrysize;
	HNode	   *buckets[H_NBUCKETS];
	HNode	   *ihead;
	HNode	   *itail;
};

HTAB *
ShmemInitHash(const char *name, long init_size, long max_size, HASHCTL *infoP, int hash_flags)
{
	HTAB	   *h = palloc(sizeof(HTAB));

	(void) name;
	(void) init_size;
	(void) max_size;
	(void) hash_flags;
	h->keysize = infoP->keysize;
	h->entrysize = infoP->entrysize;
	return h;
}

Size
hash_estimate_size(long num_entries, Size entrysize)
{
	return (Size) num_entries * entrysize;
}

uint32
get_hash_value(HTAB *hashp, const void *keyPtr)
{
	const unsigned char *k = keyPtr;
	uint32		h = 2166136261u;

	for (Size i = 0; i < hashp->keysize; i++)
		h = (h ^ k[i]) * 16777619u;
	return h;
}

void *
hash_search_with_hash_value(HTAB *hashp, const void *keyPtr, uint32 hashvalue,
							HASHACTION action, bool *foundPtr)
{
	HNode	   *n;
	uint32		b = hashvalue % H_NBUCKETS;
	HNode	  **pp = &hashp->buckets[b];

	for (n = *pp; n; pp = &n->bnext, n = n->bnext)
		if (n->hash == hashvalue && memcmp(n->data, keyPtr, hashp->keysize) == 0)
			break;

	if (foundPtr)
		*foundPtr = (n != NULL);

	switch (action)
	{
		case HASH_FIND:
			return n ? n->data : NULL;
		case HASH_ENTER:
		case HASH_ENTER_NULL:
			if (n)
				return n->data;
			n = palloc(sizeof(HNode));
			n->data = palloc(hashp->entrysize);
			n->hash = hashvalue;
			memcpy(n->data, keyPtr, hashp->keysize);
			n->bnext = hashp->buckets[b];
			hashp->buckets[b] = n;
			n->iprev = hashp->itail;
			if (hashp->itail)
				hashp->itail->inext = n;
			else
				hashp->ihead = n;
			hashp->itail = n;
			return n->data;
		case HASH_REMOVE:
			if (!n)
				return NULL;
			*pp = n->bnext;
			n->removed = true;
			if (n->iprev)
				n->iprev->inext = n->inext;
			else
				hashp->ihead = n->inext;
			if (n->inext)
				n->inext->iprev = n->iprev;
			else
				hashp->itail = n->iprev;
			return n->data;			/* memory stays valid */
		default:
			abort();
	}
}

void *
hash_search(HTAB *hashp, const void *keyPtr, HASHACTION action, bool *foundPtr)
{
	return hash_search_with_hash_value(hashp, keyPtr, get_hash_value(hashp, keyPtr), action, foundPtr);
}

void
hash_seq_init(HASH_SEQ_STATUS *status, HTAB *hashp)
{
	status->hashp = hashp;
	status->curEntry = (HASHELEMENT *) hashp->ihead;
	status->curBucket = 0;
}

void *
hash_seq_search(HASH_SEQ_STATUS *status)
{
	HNode	   *n = (HNode *) status->curEntry;

	if (n == NULL)
		return NULL;
	status->curEntry = (HASHELEMENT *) n->inext;	/* the current one may be removed */
	return n->data;
}

/* ---- locks: one process, nothing to wait for ---- */
bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	(void) lock;
	(void) mode;
	return true;
}

void
LWLockRelease(LWLock *lock)
{
	(void) lock;
}

void
LWLockInitialize(LWLock *lock, int tranche_id)
{
	(void) lock;
	(void) tranche_id;
}

int
s_lock(volatile slock_t *lock, const char *file, int line, const char *func)
{
	fprintf(stderr, "s_lock: a spinlock is held (%s:%d %s)\n", file, line, func);
	abort();
}

uint32
LockBufHdr(BufferDesc *desc)
{
	(void) desc;
	return 0;
}

void
StrategyFreeBuffer(BufferDesc *buf)
{
	(void) buf;
}

/* ---- error reporting (the original uses elog only for traces) ---- */
bool
errstart(int elevel, const char *domain)
{
	(void) domain;
	return elevel >= ERROR;
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
	fprintf(stderr, "error raised by the original at %s:%d (%s)\n", filename, lineno, funcname);
	abort();
}

int
errmsg_internal(const char *fmt,...)
{
	(void) fmt;
	return 0;
}

int
errdetail_internal(const char *fmt,...)
{
	(void) fmt;
	return 0;
}

void
initStringInfo(StringInfo str)
{
	str->maxlen = 0;
	str->len = 0;
	str->cursor = 0;
	str->data = NULL;
}

void
appendStringInfo(StringInfo str, const char *fmt,...)
{
	(void) str;
	(void) fmt;
}

void
appendStringInfoString(StringInfo str, const char *s)
{
	(void) str;
	(void) s;
}

void
PBM_DEBUG_print_pbm_state(void)
{
}

void
PBM_DEBUG_sanity_check_buffers(void)
{
}

/* ---- the clock: the time of the event (the port recorded each reading) ---- */
static uint64 ev_t[32];
static int	ev_nt = 0;
static int	ev_ti = 0;
static long clk_overrun = 0;	/* readings the original made that the port did not record */
static bool clk_live = false;

int
clock_gettime(clockid_t clk, struct timespec *ts)
{
	uint64		t;

	(void) clk;
	if (!clk_live)
		t = 0;
	else if (ev_ti < ev_nt)
		t = ev_t[ev_ti++];
	else
	{
		clk_overrun++;
		t = ev_nt > 0 ? ev_t[ev_nt - 1] : 0;
	}
	ts->tv_sec = (time_t) (t / UINT64CONST(1000000000));
	ts->tv_nsec = (long) (t % UINT64CONST(1000000000));
	return 0;
}

/* ---- the relation size and the bitmap iterator ---- */
static BlockNumber cur_rel_nblocks = 0;

BlockNumber
RelationGetNumberOfBlocksInFork(Relation relation, ForkNumber forkNum)
{
	(void) relation;
	(void) forkNum;
	return cur_rel_nblocks;
}

static BlockNumber *bm_blocks = NULL;
static uint32 bm_nblocks = 0;
static uint32 bm_pos = 0;
static TBMIterateResult bm_res;

TBMIterator *
tbm_begin_iterate(TIDBitmap *tbm)
{
	(void) tbm;
	bm_pos = 0;
	return (TBMIterator *) &bm_pos;
}

TBMIterateResult *
tbm_iterate(TBMIterator *it)
{
	(void) it;
	if (bm_pos >= bm_nblocks)
		return NULL;
	memset(&bm_res, 0, sizeof(bm_res));
	bm_res.blockno = bm_blocks[bm_pos++];
	return &bm_res;
}

void
tbm_end_iterate(TBMIterator *it)
{
	(void) it;
}

dsa_pointer
tbm_prepare_shared_iterate(TIDBitmap *tbm)
{
	(void) tbm;
	abort();
}

TBMSharedIterator *
tbm_attach_shared_iterate(dsa_area *dsa, dsa_pointer dp)
{
	(void) dsa;
	(void) dp;
	abort();
}

TBMIterateResult *
tbm_shared_iterate(TBMSharedIterator *it)
{
	(void) it;
	abort();
}

void
tbm_end_shared_iterate(TBMSharedIterator *it)
{
	(void) it;
	abort();
}

/*-------------------------------------------------------------------------
 * The program
 *-------------------------------------------------------------------------
 */

typedef struct Lines
{
	char	  **v;
	int			n;
	int			cap;
} Lines;

static void
lines_push(Lines *l, char *s)
{
	if (l->n >= l->cap)
	{
		l->cap = l->cap ? l->cap * 2 : 1024;
		l->v = realloc(l->v, sizeof(char *) * l->cap);
	}
	l->v[l->n++] = s;
}

static void
lines_free(Lines *l)
{
	for (int i = 0; i < l->n; i++)
		free(l->v[i]);
	free(l->v);
	l->v = NULL;
	l->n = l->cap = 0;
}

static char *
xvasprintf(const char *fmt, va_list ap)
{
	va_list		ap2;
	int			n;
	char	   *s;

	va_copy(ap2, ap);
	n = vsnprintf(NULL, 0, fmt, ap2);
	va_end(ap2);
	s = malloc(n + 1);
	vsnprintf(s, n + 1, fmt, ap);
	return s;
}

static char *
xsprintf(const char *fmt,...)
{
	va_list		ap;
	char	   *s;

	va_start(ap, fmt);
	s = xvasprintf(fmt, ap);
	va_end(ap);
	return s;
}

static int
cmp_str(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

/* ---- sets of ids ---- */
typedef struct IdSet
{
	uint64	   *v;
	int			n;
	int			cap;
} IdSet;

static void
idset_add(IdSet *s, uint64 id)
{
	if (s->n >= s->cap)
	{
		s->cap = s->cap ? s->cap * 2 : 64;
		s->v = realloc(s->v, sizeof(uint64) * s->cap);
	}
	s->v[s->n++] = id;
}

static bool
idset_has(const IdSet *s, uint64 id)
{
	for (int i = 0; i < s->n; i++)
		if (s->v[i] == id)
			return true;
	return false;
}

/* ids that the port dropped on its own (E1: abort cleanup) and the original keeps */
static IdSet leaked_e1;
/* ids of scans the port removed whole although they started mid-table (C7) */
static IdSet c7_ids;
/* ids of bitmap scans that the original does not remove from its scan map */
static IdSet orig_bm_leak;
/* ids of parallel sequential scans (their participants run concurrently) */
static IdSet par_ids;

/* ---- event records ---- */
typedef struct Ev
{
	uint64		seq;
	char		kind[4];
	uint64		t[32];
	int			nt;
	int			pid;
	char	   *rest;			/* "key=value key=value ..." */
} Ev;

typedef struct Snap
{
	uint64		seq;
	bool		quiet;			/* written by pbm_events_snapshot(): no other process was working */
	bool		complete;		/* ENDSNAP seen (a file cut in the middle of a snapshot is not compared) */
	off_t		off;			/* offset of the line after the SNAP header: lines are read when compared */
} Snap;

static const char *
kvfind(const char *rest, const char *key)
{
	size_t		kl = strlen(key);
	const char *p = rest;

	while ((p = strstr(p, key)) != NULL)
	{
		if ((p == rest || p[-1] == ' ') && p[kl] == '=')
			return p + kl + 1;
		p += kl;
	}
	return NULL;
}

static uint64
kvu(const char *rest, const char *key)
{
	const char *v = kvfind(rest, key);

	if (v == NULL)
	{
		fprintf(stderr, "missing field %s in: %s\n", key, rest);
		exit(2);
	}
	return strtoull(v, NULL, 10);
}

static uint64
kvx(const char *rest, const char *key)
{
	const char *v = kvfind(rest, key);

	if (v == NULL)
	{
		fprintf(stderr, "missing field %s in: %s\n", key, rest);
		exit(2);
	}
	return strtoull(v, NULL, 16);
}

static void
kvrel(const char *rest, const char *key, RelFileNode *rn)
{
	const char *v = kvfind(rest, key);
	unsigned	a,
				b,
				c;

	if (v == NULL || sscanf(v, "%u.%u.%u", &a, &b, &c) != 3)
	{
		fprintf(stderr, "bad %s in: %s\n", key, rest);
		exit(2);
	}
	rn->spcNode = a;
	rn->dbNode = b;
	rn->relNode = c;
}

static double
bits_to_double(uint64 v)
{
	double		d;

	memcpy(&d, &v, sizeof(d));
	return d;
}

/* ---- fake relations, scans ---- */
static RelationData *
get_rel(const RelFileNode *rn)
{
	static RelationData **rels = NULL;
	static int	nrels = 0;

	for (int i = 0; i < nrels; i++)
		if (memcmp(&rels[i]->rd_node, rn, sizeof(*rn)) == 0)
			return rels[i];
	rels = realloc(rels, sizeof(*rels) * (nrels + 1));
	rels[nrels] = palloc(sizeof(RelationData));
	rels[nrels]->rd_node = *rn;
	return rels[nrels++];
}

enum
{
	K_SEQ, K_BITMAP, K_INDEX
};

typedef struct Reg
{
	uint64		id;
	int			kind;
	bool		par;
	bool		alive;
	void	   *scan;			/* HeapScanDescData / BitmapHeapScanState / IndexScanState */
	void	   *ps;				/* ParallelBlockTableScanDescData / ParallelIndexScanDescData */
	RelationData *rel;
	void	   *scandesc;		/* IndexScanDescData of the leader */
} Reg;

static Reg *regs = NULL;
static int	nregs = 0;
static int	capregs = 0;

static Reg *
reg_find(uint64 id, int kind)
{
	for (int i = nregs - 1; i >= 0; i--)
		if (regs[i].id == id && regs[i].kind == kind && regs[i].alive)
			return &regs[i];
	return NULL;
}

static Reg *
reg_new(uint64 id, int kind)
{
	if (nregs >= capregs)
	{
		capregs = capregs ? capregs * 2 : 256;
		regs = realloc(regs, sizeof(Reg) * capregs);
	}
	memset(&regs[nregs], 0, sizeof(Reg));
	regs[nregs].id = id;
	regs[nregs].kind = kind;
	regs[nregs].alive = true;
	return &regs[nregs++];
}

/* participants of parallel sequential scans: one descriptor per (scan, process) */
typedef struct Worker
{
	uint64		id;
	int			pid;
	HeapScanDescData *hs;
	ParallelBlockTableScanWorkerData pw;
} Worker;
static Worker **workers = NULL;
static int	nworkers = 0;

static Worker *
worker_get(uint64 id, int pid, Reg *r, bool create)
{
	Worker	   *w;

	for (int i = nworkers - 1; i >= 0; i--)
		if (workers[i]->id == id && workers[i]->pid == pid)
			return workers[i];
	if (!create)
		return NULL;
	workers = realloc(workers, sizeof(Worker *) * (nworkers + 1));
	w = palloc(sizeof(Worker));		/* the address must stay: the descriptor points to pw */
	workers[nworkers++] = w;
	w->id = id;
	w->pid = pid;
	w->hs = palloc(sizeof(HeapScanDescData));
	w->hs->rs_base.rs_rd = r->rel;
	w->hs->rs_base.rs_parallel = (ParallelTableScanDesc) r->ps;
	w->hs->rs_parallelworkerdata = &w->pw;
	return w;
}

/* ---- counters of the replay ---- */
static long n_events[32];
static const char *event_names[] = {"NB", "EV", "AC", "SR", "SP", "PI", "PP", "BR", "BP", "UN", "UA", "IR", "IP", "IC", "IU", "CFG"};
#define N_KINDS 16
static long n_ev_by_kind[N_KINDS];
static long n_clock_fewer = 0;	/* readings recorded by the port that the original did not make */
static long n_clock_more = 0;	/* events where the original read the clock more often */
static long n_notes = 0;
static long n_filter_mismatch = 0;		/* the port reported where the original's own filter would not call */
static long n_idmismatch = 0;
static long n_not_registered_orig = 0;

static int
kind_index(const char *k)
{
	for (int i = 0; i < N_KINDS; i++)
		if (strcmp(event_names[i], k) == 0)
			return i;
	return -1;
}

static void
note(const char *fmt,...)
{
	va_list		ap;

	if (n_notes++ < 40)
	{
		va_start(ap, fmt);
		fprintf(stderr, "NOTE: ");
		vfprintf(stderr, fmt, ap);
		fprintf(stderr, "\n");
		va_end(ap);
	}
}

/* ---- immediate checks: values the port recorded after an event (ck_*) ---- */
static long n_ck = 0;
static long n_ck_bad = 0;
static long ck_kind_bad[4];	/* SP, BP, PP, UN */
static long ck_kind_n[4];
static int
ck_idx(const char *w)
{
	return strcmp(w, "SP") == 0 ? 0 : strcmp(w, "BP") == 0 ? 1 : strcmp(w, "PP") == 0 ? 2 : 3;
}

static void
ck_scan(const Ev *e, uint64 id, const char *what)
{
	const char *vbs = kvfind(e->rest, "ck_bs");
	const char *vsp = kvfind(e->rest, "ck_sp");
	bool		found;
	uint64		key = id;
	ScanHashEntry *s;

	if (vbs == NULL || vsp == NULL)
		return;
	s = hash_search(pbm->ScanMap, &key, HASH_FIND, &found);
	n_ck++;
	ck_kind_n[ck_idx(what)]++;
	if (s == NULL)
	{
		n_ck_bad++;
		ck_kind_bad[ck_idx(what)]++;
		note("%s seq %" PRIu64 ": scan %" PRIu64 " not in the original's map", what, e->seq, id);
		return;
	}
	{
		SharedScanStats st = s->data.stats;
		uint32		sp;

		memcpy(&sp, &st.est_speed, sizeof(sp));
		if (st.blocks_scanned != (uint32) strtoul(vbs, NULL, 10) || sp != (uint32) strtoul(vsp, NULL, 16))
		{
			n_ck_bad++;
			ck_kind_bad[ck_idx(what)]++;
			note("%s seq %" PRIu64 " scan %" PRIu64 ": port bs=%s sp=%.8s, original bs=%u sp=%08x",
				 what, e->seq, id, vbs, vsp, st.blocks_scanned, sp);
		}
	}
}

/* ---- apply one event to the original ---- */
static bool *buf_valid = NULL;
static bool trace_x = false;

static uint32
float_bits_g(float f)
{
	uint32		v;

	memcpy(&v, &f, sizeof(v));
	return v;
}

static BufferDesc *
orig_buf(int id)
{
	if (id < 0 || id >= NBuffers)
	{
		fprintf(stderr, "buffer id %d out of range\n", id);
		exit(2);
	}
	return GetBufferDescriptor(id);
}

static void
apply_event(Ev *e)
{
	const char *r = e->rest;
	int			ki = kind_index(e->kind);

	if (ki >= 0)
		n_ev_by_kind[ki]++;

	ev_nt = e->nt;
	for (int i = 0; i < e->nt; i++)
		ev_t[i] = e->t[i];
	ev_ti = 0;
	clk_live = true;

	if (strcmp(e->kind, "NB") == 0)
	{
		BufferDesc *b = orig_buf((int) kvu(r, "buf"));
		const char *tg = kvfind(r, "tag");
		unsigned	s,
					d,
					rl,
					blk;
		int			f;

		if (sscanf(tg, "%u.%u.%u.%d.%u", &s, &d, &rl, &f, &blk) != 5)
			exit(2);
		b->tag.rnode.spcNode = s;
		b->tag.rnode.dbNode = d;
		b->tag.rnode.relNode = rl;
		b->tag.forkNum = f;
		b->tag.blockNum = blk;
		PbmNewBuffer(b);
		buf_valid[b->buf_id] = true;
	}
	else if (strcmp(e->kind, "EV") == 0)
	{
		BufferDesc *b = orig_buf((int) kvu(r, "buf"));

		PbmOnEvictBuffer(b);
		b->tag.blockNum = InvalidBlockNumber;
		buf_valid[b->buf_id] = false;
	}
	else if (strcmp(e->kind, "AC") == 0)
		PbmOnAccessBuffer(orig_buf((int) kvu(r, "buf")));
	else if (strcmp(e->kind, "SR") == 0)
	{
		uint64		id = kvu(r, "id");
		bool		par = kvu(r, "par") != 0;
		RelFileNode rn;
		HeapScanDescData *hs;
		Reg		   *g;
		ParallelBlockTableScanDescData *ps = NULL;
		ParallelContext pctx;

		kvrel(r, "rel", &rn);
		g = reg_new(id, K_SEQ);
		g->par = par;
		if (par)
			idset_add(&par_ids, id);
		g->rel = get_rel(&rn);
		hs = palloc(sizeof(HeapScanDescData));
		hs->rs_base.rs_rd = g->rel;
		hs->rs_startblock = (BlockNumber) kvu(r, "start");
		hs->rs_nblocks = (BlockNumber) kvu(r, "nblocks");
		hs->pbmSharedScanData = NULL;
		if (par)
		{
			ps = palloc(sizeof(ParallelBlockTableScanDescData));
			ps->phs_startblock = (BlockNumber) kvu(r, "start");
			ps->phs_nblocks = (BlockNumber) kvu(r, "nblocks");
			pg_atomic_init_u64(&ps->phs_nallocated, 0);
			ps->pbm_nscanned = 0;
			ps->pbm_est_scan_speed = 0.0f;
			ps->pbmSharedScanData = NULL;
			hs->rs_base.rs_parallel = (ParallelTableScanDesc) ps;
			memset(&pctx, 0, sizeof(pctx));
			pctx.nworkers_to_launch = (int) kvu(r, "nw") - 1;
			g->ps = ps;
		}
		g->scan = hs;
		PBM_RegisterSeqScan(hs, par ? &pctx : NULL);
		if (hs->pbmSharedScanData == NULL)
		{
			n_not_registered_orig++;
			note("seq scan %" PRIu64 ": the port registered it, the original did not", id);
			g->alive = false;
		}
		else if ((uint64) hs->scanId != id)
		{
			n_idmismatch++;
			note("seq scan id: port %" PRIu64 ", original %" PRIu64, id, (uint64) hs->scanId);
		}
	}
	else if (strcmp(e->kind, "SP") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_SEQ);
		HeapScanDescData *hs;
		BlockNumber pos = (BlockNumber) kvu(r, "pos");

		if (g == NULL)
			return;
		hs = g->scan;
		/* the original calls the report only when the position enters a new group */
		if (BLOCK_GROUP(hs->pbmLocalScanStats.last_pos) == BLOCK_GROUP(pos))
			n_filter_mismatch++;
		internal_PBM_ReportSeqScanPosition(hs, pos);
		ck_scan(e, g->id, "SP");
	}
	else if (strcmp(e->kind, "PI") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_SEQ);
		Worker	   *w;
		bool		ld = kvu(r, "ld") != 0;

		if (g == NULL)
			return;
		w = worker_get(g->id, e->pid, g, true);
		w->pw.phsw_chunk_size = (uint32) kvu(r, "cs");
		if (ld)
		{
			/* the leader is the scan descriptor that registered the scan */
			HeapScanDescData *hs = g->scan;

			hs->rs_parallelworkerdata = &w->pw;
			w->hs = hs;
		}
		PBM_InitParallelSeqScan(w->hs, (BlockNumber) kvu(r, "pos"));
	}
	else if (strcmp(e->kind, "PP") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_SEQ);
		Worker	   *w;
		BlockNumber cur = (BlockNumber) kvu(r, "cur");
		BlockNumber nw = (BlockNumber) kvu(r, "new");
		ParallelBlockTableScanDescData *ps;

		if (g == NULL)
			return;
		w = worker_get(g->id, e->pid, g, false);
		if (w == NULL)
		{
			note("parallel report of scan %" PRIu64 " from pid %d without participant init", g->id, e->pid);
			return;
		}
		ps = (ParallelBlockTableScanDescData *) g->ps;
		pg_atomic_write_u64(&ps->phs_nallocated, kvu(r, "nal"));
		w->pw.phsw_chunk_size = (uint32) kvu(r, "cs");
		/* the original calls the report on a new block group or a jump only */
		if (BLOCK_GROUP(cur) == BLOCK_GROUP(w->pw.pbm_last_reported_pos) && nw == cur + 1 &&
			nw != InvalidBlockNumber)
			n_filter_mismatch++;
		internal_PBM_ParallelWorker_ReportSeqScanPosition(w->hs, ps, cur, nw);
		if (kvu(r, "ld"))
			ck_scan(e, g->id, "PP");
	}
	else if (strcmp(e->kind, "UN") == 0)
	{
		uint64		id = kvu(r, "id");
		bool		bm = kvu(r, "bm") != 0;
		Reg		   *g = reg_find(id, bm ? K_BITMAP : K_SEQ);

		if (g == NULL)
			return;
		if (kvu(r, "c7"))
			idset_add(&c7_ids, id);
		if (bm)
		{
			PBM_UnregisterBitmapScan(g->scan, "");
			/* the original keeps the scan entry when the bitmap scan has consumed all its groups */
			{
				bool		found;
				uint64		key = id;

				hash_search(pbm->ScanMap, &key, HASH_FIND, &found);
				if (found)
					idset_add(&orig_bm_leak, id);
			}
		}
		else
			PBM_UnregisterSeqScan(g->scan);
		g->alive = false;
		{
			const char *ck = kvfind(r, "ck_is");

			if (ck)
			{
				uint32		v = float_bits_g(pbm->initial_est_speed);

				n_ck++;
				ck_kind_n[3]++;
				if (v != (uint32) strtoul(ck, NULL, 16))
				{
					n_ck_bad++;
					ck_kind_bad[3]++;
					note("UN seq %" PRIu64 " scan %" PRIu64 ": initial speed port %.8s, original %08x", e->seq, id, ck, v);
				}
			}
		}
	}
	else if (strcmp(e->kind, "UA") == 0)
	{
		uint64		id = kvu(r, "id");
		const char *k = kvfind(r, "kind");

		/* A1 (E1): the original does not clean up after an aborted transaction */
		idset_add(&leaked_e1, id);
		if (k && strncmp(k, "idx", 3) == 0)
		{
			Reg		   *g = reg_find(id, K_INDEX);

			if (g)
				g->alive = false;
		}
		else
		{
			Reg		   *g = reg_find(id, K_SEQ);

			if (g == NULL)
				g = reg_find(id, K_BITMAP);
			if (g)
				g->alive = false;
		}
	}
	else if (strcmp(e->kind, "BR") == 0)
	{
		uint64		id = kvu(r, "id");
		RelFileNode rn;
		BitmapHeapScanState *bs;
		Reg		   *g;
		const char *v = kvfind(r, "v");
		uint32		len = (uint32) kvu(r, "len");
		uint32		cap = 0;
		static EState es;

		kvrel(r, "rel", &rn);
		cur_rel_nblocks = (BlockNumber) kvu(r, "nblocks");
		g = reg_new(id, K_BITMAP);
		g->rel = get_rel(&rn);
		bs = palloc(sizeof(BitmapHeapScanState));
		bs->ss.ss_currentRelation = g->rel;
		bs->ss.ps.state = &es;
		bs->pstate = NULL;
		bs->tbm = NULL;
		bs->pbmSharedScanData = NULL;

		free(bm_blocks);
		bm_blocks = NULL;
		bm_nblocks = 0;
		for (uint32 i = 0; i < len; i++)
		{
			char	   *end;
			uint32		grp = (uint32) strtoul(v, &end, 10);
			uint32		n = (uint32) strtoul(end + 1, &end, 10);

			v = (*end == ',') ? end + 1 : end;
			if (bm_nblocks + n > cap)
			{
				cap = (bm_nblocks + n) * 2;
				bm_blocks = realloc(bm_blocks, sizeof(BlockNumber) * cap);
			}
			/* n distinct blocks in the group: the original only counts them by group */
			for (uint32 k = 0; k < n; k++)
				bm_blocks[bm_nblocks++] = (grp << PBM_BLOCK_GROUP_SHIFT) + k;
		}
		g->scan = bs;
		PBM_RegisterBitmapScan(bs);
		if (bs->pbmSharedScanData == NULL)
		{
			n_not_registered_orig++;
			note("bitmap scan %" PRIu64 ": the port registered it, the original did not", id);
			g->alive = false;
		}
		else if ((uint64) bs->scanId != id)
		{
			n_idmismatch++;
			note("bitmap scan id: port %" PRIu64 ", original %" PRIu64, id, (uint64) bs->scanId);
		}
	}
	else if (strcmp(e->kind, "BP") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_BITMAP);
		BitmapHeapScanState *bs;
		BlockNumber pos = (BlockNumber) kvu(r, "pos");

		if (g == NULL)
			return;
		bs = g->scan;
		if (BLOCK_GROUP(pos) == BLOCK_GROUP(bs->pbmLocalScanData.last_pos))
			n_filter_mismatch++;
		internal_PBM_ReportBitmapScanPosition(bs, pos);
		ck_scan(e, g->id, "BP");
	}
	else if (strcmp(e->kind, "IR") == 0)
	{
		uint64		id = kvu(r, "id");
		RelFileNode rn;
		Reg		   *g;
		IndexScanState *is;
		IndexScanDescData *sd;
		ParallelIndexScanDescData *pscan = NULL;
		Plan	   *plan;
		static EState es;

		kvrel(r, "rel", &rn);
		cur_rel_nblocks = (BlockNumber) kvu(r, "nblocks");
		g = reg_new(id, K_INDEX);
		g->par = kvu(r, "par") != 0;
		g->rel = get_rel(&rn);
		is = palloc(sizeof(IndexScanState));
		plan = palloc(sizeof(Plan));
		sd = palloc(sizeof(IndexScanDescData));
		plan->plan_rows = bits_to_double(kvx(r, "rows"));
		plan->plan_loops = bits_to_double(kvx(r, "loops"));
		plan->plan_idx_correlation = bits_to_double(kvx(r, "corr"));
		plan->plan_rel_tuples = bits_to_double(kvx(r, "tuples"));
		is->ss.ss_currentRelation = g->rel;
		is->ss.ps.plan = plan;
		is->ss.ps.state = &es;
		is->iss_ScanDesc = sd;
		sd->pbm_stats = NULL;
		if (g->par)
		{
			pscan = palloc(sizeof(ParallelIndexScanDescData));
			pscan->pbm_stats = NULL;
			g->ps = pscan;
		}
		g->scan = is;
		g->scandesc = sd;
		PBM_RegisterIndexScan(is, pscan);
		if (sd->pbm_stats == NULL)
		{
			n_not_registered_orig++;
			note("index scan %" PRIu64 ": the port registered it, the original did not", id);
			g->alive = false;
		}
		else if ((uint64) sd->pbm_stats->id != id)
		{
			n_idmismatch++;
			note("index scan id: port %" PRIu64 ", original %" PRIu64, id, (uint64) sd->pbm_stats->id);
		}
	}
	else if (strcmp(e->kind, "IP") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_INDEX);
		IndexScanDescData *sd;
		IndexScanDescData tmp;
		IndexFetchHeapData fetch;
		RelFileNode irn;
		int			buf;

		if (g == NULL)
			return;
		if (kvu(r, "ld"))
			sd = g->scandesc;
		else
		{
			/* a parallel worker that did not register: only the shared entry */
			memset(&tmp, 0, sizeof(tmp));
			tmp.parallel_scan = g->ps;
			sd = &tmp;
		}
		memset(&fetch, 0, sizeof(fetch));
		buf = (int) (int64) strtoll(kvfind(r, "buf"), NULL, 10);
		fetch.xs_cbuf = buf + 1;
		memset(&irn, 0, sizeof(irn));
		irn.relNode = (Oid) kvu(r, "idx");
		{
			RelationData ird;

			memset(&ird, 0, sizeof(ird));
			ird.rd_node = irn;
			sd->indexRelation = &ird;
			sd->xs_heapfetch = (IndexFetchTableData *) &fetch;
			ItemPointerSet(&sd->xs_heaptid, (BlockNumber) kvu(r, "blk"), (OffsetNumber) kvu(r, "tup"));
			if (buf >= 0)
				PBM_ReportIndexScanPosition(sd);
			sd->indexRelation = NULL;
		}
	}
	else if (strcmp(e->kind, "IC") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_INDEX);

		if (g)
			PBM_ReportIndexScanRescan(g->scan);
	}
	else if (strcmp(e->kind, "IU") == 0)
	{
		Reg		   *g = reg_find(kvu(r, "id"), K_INDEX);

		if (g)
		{
			PBM_UnregisterIndexScan(g->scan);
			g->alive = false;
		}
	}
	else if (strcmp(e->kind, "CK") == 0)
	{
		/* marker of pbm_events_snapshot(): nothing to apply */
	}
	else
	{
		fprintf(stderr, "unknown event kind %s\n", e->kind);
		exit(2);
	}

	if (ev_ti < ev_nt)
		n_clock_fewer++;
	clk_live = false;
	if (trace_x && (strcmp(e->kind, "UN") == 0 || strcmp(e->kind, "IU") == 0))
		fprintf(stderr, "X after %s seq %" PRIu64 " (%s): is=%08x iis=%08x\n", e->kind, e->seq, e->rest,
				float_bits_g(pbm->initial_est_speed), float_bits_g(pbm->initial_est_idx_speed));
}

/*-------------------------------------------------------------------------
 * Canonical state of the original (same text as pbm_events.c)
 *-------------------------------------------------------------------------
 */
static long excl_e1_elems = 0;
static long excl_e1_scans = 0;
static long excl_c7_elems = 0;
static long excl_bm_leak = 0;
static long excl_unexplained_orphans = 0;
static long excl_empty_groups = 0;

static bool
scan_in_map(uint64 id)
{
	bool		found;
	uint64		key = id;

	hash_search(pbm->ScanMap, &key, HASH_FIND, &found);
	return found;
}

typedef struct Tok
{
	uint64		id;
	uint32		bb;
} Tok;

static int
cmp_tok(const void *a, const void *b)
{
	const Tok  *x = a;
	const Tok  *y = b;

	if (x->id != y->id)
		return x->id < y->id ? -1 : 1;
	if (x->bb != y->bb)
		return x->bb < y->bb ? -1 : 1;
	return 0;
}

static uint32
float_bits(float f)
{
	uint32		v;

	memcpy(&v, &f, sizeof(v));
	return v;
}

static uint64
double_bits(double d)
{
	uint64		v;

	memcpy(&v, &d, sizeof(v));
	return v;
}

static char *
cat(char *s, const char *fmt,...)
{
	va_list		ap;
	char	   *t;
	char	   *r;

	va_start(ap, fmt);
	t = xvasprintf(fmt, ap);
	va_end(ap);
	r = xsprintf("%s%s", s, t);
	free(s);
	free(t);
	return r;
}

static void
dump_orig(Lines *L)
{
	HASH_SEQ_STATUS hs;
	void	   *ent;

	/* global speeds */
	lines_push(L, xsprintf("X is=%08x iis=%08x", float_bits(pbm->initial_est_speed),
						   float_bits(pbm->initial_est_idx_speed)));

	/* scans */
	hash_seq_init(&hs, pbm->ScanMap);
	while ((ent = hash_seq_search(&hs)) != NULL)
	{
		ScanHashEntry *s = ent;
		SharedScanStats st;
		char	   *line;
		bool		par = (s->data.pbscan != NULL);

		if (idset_has(&leaked_e1, s->id))
		{
			excl_e1_scans++;
			continue;
		}
		if (idset_has(&orig_bm_leak, s->id))
		{
			excl_bm_leak++;
			continue;
		}
		st = s->data.stats;
		line = xsprintf("S id=%" PRIu64 " rel=%u.%u.%u fork=%d start=%u nblocks=%u par=%d bs=%u sp=%08x",
						(uint64) s->id, s->data.tbl.rnode.spcNode, s->data.tbl.rnode.dbNode,
						s->data.tbl.rnode.relNode, (int) s->data.tbl.forkNum, s->data.startBlock,
						s->data.nblocks, par, st.blocks_scanned, float_bits(st.est_speed));
		if (par)
			line = cat(line, " nw=%u nal=%" PRIu64 " cs=%u", s->data.pseq.nworkers,
					   (uint64) s->data.pseq.nalloced, s->data.pseq.chunk_size);
		lines_push(L, line);
	}

	/* block groups */
	hash_seq_init(&hs, pbm->BlockGroupMap);
	while ((ent = hash_seq_search(&hs)) != NULL)
	{
		BlockGroupHashEntry *seg = ent;

		for (int i = 0; i < BLOCK_GROUP_SEG_SIZE; i++)
		{
			BlockGroupData *bg = &seg->groups[i];
			Tok		   *tok = NULL;
			int			ntok = 0,
						cap = 0;
			slist_iter	it;
			char	   *line;
			int			cur;
			int			nbuf = 0;

			slist_foreach(it, &bg->scans_list)
			{
				BlockGroupScanListElem *el = slist_container(BlockGroupScanListElem, slist, it.cur);

				if (idset_has(&leaked_e1, el->scan_id))
				{
					excl_e1_elems++;
					continue;
				}
				if (idset_has(&orig_bm_leak, el->scan_id))
				{
					excl_bm_leak++;
					continue;
				}
				if (!scan_in_map(el->scan_id))
				{
					/* a scan entry that is gone: the original left the element behind */
					if (idset_has(&c7_ids, el->scan_id))
						excl_c7_elems++;
					else
						excl_unexplained_orphans++;
					continue;
				}
				if (ntok >= cap)
				{
					cap = cap ? cap * 2 : 4;
					tok = realloc(tok, sizeof(Tok) * cap);
				}
				tok[ntok].id = el->scan_id;
				tok[ntok].bb = el->blocks_behind;
				ntok++;
			}
			if (ntok == 0 && bg->buffers_head == FREENEXT_END_OF_LIST)
			{
				excl_empty_groups++;
				free(tok);
				continue;
			}
			if (ntok > 1)
				qsort(tok, ntok, sizeof(Tok), cmp_tok);
			line = xsprintf("G %u.%u.%u.%d.%u scans=", seg->key.rnode.spcNode, seg->key.rnode.dbNode,
							seg->key.rnode.relNode, (int) seg->key.forkNum,
							seg->key.seg * BLOCK_GROUP_SEG_SIZE + i);
			for (int k = 0; k < ntok; k++)
				line = cat(line, "%s%" PRIu64 ":%u", k ? "," : "", tok[k].id, tok[k].bb);
			line = cat(line, " bufs=");
			for (cur = bg->buffers_head; cur != FREENEXT_END_OF_LIST && nbuf <= NBuffers;
				 cur = GetBufferDescriptor(cur)->pbm_bgroup_next, nbuf++)
				line = cat(line, "%s%d", nbuf ? "," : "", cur);
			lines_push(L, line);
			free(tok);
		}
	}

	/* index scans */
	if (pbm->IndexScanMap != NULL)
	{
		hash_seq_init(&hs, pbm->IndexScanMap);
		while ((ent = hash_seq_search(&hs)) != NULL)
		{
			IndexScanHashEntry *rel = ent;
			int			n = 0;
			dlist_iter	it;

			dlist_foreach(it, &rel->dlist)
			{
				IndexScanStatsEntry *s = dlist_container(IndexScanStatsEntry, dlist, it.cur);
				char	   *line;

				if (idset_has(&leaked_e1, s->id))
				{
					excl_e1_scans++;
					continue;
				}
				n++;
				line = xsprintf("I id=%" PRIu64 " rel=%u.%u.%u pr=%016" PRIx64 " pl=%016" PRIx64
								" nb=%u apb=%016" PRIx64 " co=%016" PRIx64 " rt=%016" PRIx64 " rtpb=%016" PRIx64
								" tc=%" PRIu64 " lc=%u ctl=%" PRIu64 " cb=%u mbpk=%u fbck=%u ctk=%" PRIu64
								" td=%016" PRIx64 " es=%016" PRIx64 " lsut=%" PRIu64 " lsuc=%" PRIu64
								" trd=%" PRIu64 " ls=%d lsid=%" PRIu64 " lsd=%" PRIu64,
								(uint64) s->id, rel->key.spcNode, rel->key.dbNode, rel->key.relNode,
								double_bits(s->plan_rows), double_bits(s->plan_loops),
								s->nblocks, double_bits(s->accesses_per_block),
								double_bits(s->correlation), double_bits(s->rel_tuples),
								double_bits(s->rel_tuples_per_block),
								(uint64) s->total_count, (uint32) s->loop_count,
								(uint64) s->count_this_loop, (uint32) s->cur_blk,
								(uint32) s->max_blk_prev_key, (uint32) s->first_blk_cur_key,
								(uint64) s->count_this_key,
								double_bits(s->tuple_density), double_bits(s->est_speed),
								(uint64) s->last_stats_update_t, (uint64) s->last_stats_update_count,
								(uint64) s->trailing_delay,
								s->leading_scan != NULL, (uint64) s->leading_scan_id,
								(uint64) s->leading_scan_delay);
				if (pbm_idx_scan_num_counts > 0)
				{
					line = cat(line, " c=");
					for (int i = 0; i < pbm_idx_scan_num_counts; i++)
						line = cat(line, "%s%u", i ? "," : "", (uint32) s->counts[i]);
				}
				lines_push(L, line);
			}
			lines_push(L, xsprintf("IR rel=%u.%u.%u n=%d", rel->key.spcNode, rel->key.dbNode,
								   rel->key.relNode, n));
		}
	}

	/* buffers */
	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *bd;
		PbmBufferDescStats *m;
		char	   *line;

		if (!buf_valid[i])
			continue;
		bd = GetBufferDescriptor(i);
		m = &pbm->buffer_stats[i].stats;
		line = xsprintf("B id=%d tag=%u.%u.%u.%d.%u grp=%u ovf=0 is=%d n=%d avg=%016" PRIx64
						" last=%" PRIu64 " tr=%" PRIu64,
						i, bd->tag.rnode.spcNode, bd->tag.rnode.dbNode, bd->tag.rnode.relNode,
						(int) bd->tag.forkNum, bd->tag.blockNum, BLOCK_GROUP(bd->tag.blockNum),
						m->pbm_iscan_stats != NULL, m->nrecent_accesses,
						double_bits(m->avg_recent_inter_access), (uint64) m->last_access,
						(uint64) m->trailing_idx_next_access);
		for (int k = 0; k < PBM_IDX_NUM_MARKERS; k++)
		{
			const struct PbmBufferIdxScanMarker *mk = &m->idx_markers[k];

			if (mk->entry == NULL)
				line = cat(line, " m%d=-", k);
			else
				line = cat(line, " m%d=%u,%u,%u,%u,%" PRIu64, k, mk->scan_id, mk->scan_loop_num,
						   mk->idx_rel_id, (uint32) mk->tuple, (uint64) mk->access_time);
		}
		lines_push(L, line);
	}

	qsort(L->v, L->n, sizeof(char *), cmp_str);
}

/*-------------------------------------------------------------------------
 * Comparison
 *-------------------------------------------------------------------------
 */
typedef struct Section
{
	const char *prefix;
	const char *name;
	long		compared;		/* lines compared (in the port's snapshots) */
	long		differ;			/* lines that differ (either side) */
	long		only_port;
	long		only_orig;
} Section;

static Section sections[] = {
	{"S ", "scans", 0, 0, 0, 0},
	{"G ", "block groups", 0, 0, 0, 0},
	{"B ", "buffers", 0, 0, 0, 0},
	{"I ", "index scans", 0, 0, 0, 0},
	{"IR", "index scan maps", 0, 0, 0, 0},
	{"X ", "global speeds", 0, 0, 0, 0},
};
#define N_SECTIONS 6

static Section *
section_of(const char *line)
{
	for (int i = 0; i < N_SECTIONS; i++)
		if (strncmp(line, sections[i].prefix, 2) == 0)
			return &sections[i];
	return NULL;
}

static bool scans_only = false;
static long shown_diffs = 0;
static long max_show = 12;
static long n_snaps = 0;
static long n_quiet = 0;
static long n_quiet_bad = 0;
static long n_snaps_bad = 0;
static uint64 first_bad_seq = 0;

static void
show_diff(uint64 seq, const char *side, const char *line)
{
	if (shown_diffs < max_show)
	{
		fprintf(stdout, "  DIFF @%" PRIu64 " %s: %s\n", seq, side, line);
		shown_diffs++;
	}
}

/*
 * --scans-only: for runs with several processes the order of the events of the
 * buffers (loads, evictions, accesses) in the file is not the order in which the
 * state changed; only the scans, the scan lists of the block groups and the
 * global speeds are compared (buffer lines and the buffer chain are dropped).
 */
static void
filter_scans_only(Lines *l)
{
	int			k = 0;

	for (int i = 0; i < l->n; i++)
	{
		char	   *s = l->v[i];

		if (s[0] == 'B' && s[1] == ' ')
		{
			free(s);
			continue;
		}
		if (s[0] == 'G' && s[1] == ' ')
		{
			char	   *b = strstr(s, " bufs=");

			if (b)
				*b = '\0';
		}
		l->v[k++] = s;
	}
	l->n = k;
}

/*
 * Parallel sequential scans: the participants are separate processes and the
 * order of their updates of the shared counters (blocks scanned, blocks
 * allocated, the scan lists of the block groups) is not the order of the
 * sequence numbers of the events.  In a snapshot taken while participants run,
 * these three things are not compared (they are compared in the snapshots taken
 * when no other process works, q=1); the speeds, the number of workers, the
 * chunk size and everything else are.  Returns the number of lines changed.
 */
static long masked_lines = 0;

static void
mask_par(Lines *l)
{
	for (int i = 0; i < l->n; i++)
	{
		char	   *s = l->v[i];
		char	   *ns = NULL;

		if (s[0] == 'S' && s[1] == ' ' && strstr(s, " par=1 "))
		{
			/* " bs=<n>" and " nal=<n>" become " bs=*" and " nal=*" */
			char	   *a = strstr(s, " bs=");
			char	   *c = strstr(s, " nal=");

			if (a && c && a < c)
			{
				char	   *a_end = a + 4;
				char	   *c_end = c + 5;

				while (isdigit((unsigned char) *a_end))
					a_end++;
				while (isdigit((unsigned char) *c_end))
					c_end++;
				ns = xsprintf("%.*s bs=*%.*s nal=*%s", (int) (a - s), s, (int) (c - a_end), a_end, c_end);
			}
		}
		else if (s[0] == 'G' && s[1] == ' ')
		{
			char	   *sc = strstr(s, " scans=");
			char	   *bf = strstr(s, " bufs=");

			if (sc && bf == NULL)
				bf = s + strlen(s);		/* --scans-only already dropped the buffer chain */
			if (sc && bf)
			{
				char	   *out = xsprintf("%.*s scans=", (int) (sc - s), s);
				char	   *p = sc + strlen(" scans=");
				bool		first = true;
				bool		changed = false;

				while (p < bf)
				{
					char	   *end = p;
					uint64		id;

					while (end < bf && *end != ',')
						end++;
					id = strtoull(p, NULL, 10);
					if (idset_has(&par_ids, id))
						changed = true;
					else
					{
						char	   *o2 = xsprintf("%s%s%.*s", out, first ? "" : ",", (int) (end - p), p);

						free(out);
						out = o2;
						first = false;
					}
					p = (end < bf) ? end + 1 : end;
				}
				if (changed)
				{
					ns = xsprintf("%s%s", out, bf);
				}
				free(out);
			}
		}
		if (ns)
		{
			free(l->v[i]);
			l->v[i] = ns;
			masked_lines++;
		}
	}
	qsort(l->v, l->n, sizeof(char *), cmp_str);
}

static bool
compare_snapshot(uint64 seq, Lines *port, Lines *orig, bool quiet)
{
	int			i = 0,
				j = 0;
	long		ndiff = 0;

	if (scans_only)
	{
		filter_scans_only(port);
		filter_scans_only(orig);
	}
	if (!quiet && par_ids.n > 0)
	{
		mask_par(port);
		mask_par(orig);
	}
	if (scans_only)
	{
		/* a block group with no scan left says nothing without its buffers */
		Lines	   *sides[2] = {port, orig};

		for (int sd = 0; sd < 2; sd++)
		{
			int			k = 0;

			for (int x = 0; x < sides[sd]->n; x++)
			{
				char	   *ln = sides[sd]->v[x];
				size_t		n = strlen(ln);

				if (ln[0] == 'G' && n >= 7 && strcmp(ln + n - 7, " scans=") == 0)
					free(ln);
				else
					sides[sd]->v[k++] = ln;
			}
			sides[sd]->n = k;
		}
	}

	while (i < port->n || j < orig->n)
	{
		int			c;

		if (i >= port->n)
			c = 1;
		else if (j >= orig->n)
			c = -1;
		else
			c = strcmp(port->v[i], orig->v[j]);

		if (c == 0)
		{
			Section *s = section_of(port->v[i]);

			if (s)
				s->compared++;
			i++;
			j++;
		}
		else if (c < 0)
		{
			Section *s = section_of(port->v[i]);

			if (s)
			{
				s->compared++;
				s->differ++;
				s->only_port++;
			}
			show_diff(seq, "port    ", port->v[i]);
			ndiff++;
			i++;
		}
		else
		{
			Section *s = section_of(orig->v[j]);

			if (s)
			{
				s->differ++;
				s->only_orig++;
			}
			show_diff(seq, "original", orig->v[j]);
			ndiff++;
			j++;
		}
	}
	return ndiff == 0;
}

/*-------------------------------------------------------------------------
 * Input
 *-------------------------------------------------------------------------
 */
static int
cmp_ev(const void *a, const void *b)
{
	const Ev   *x = a;
	const Ev   *y = b;

	if (x->seq != y->seq)
		return x->seq < y->seq ? -1 : 1;
	return 0;
}

static int
cmp_snap(const void *a, const void *b)
{
	const Snap *x = a;
	const Snap *y = b;

	if (x->seq != y->seq)
		return x->seq < y->seq ? -1 : 1;
	return 0;
}

static void
usage(void)
{
	fprintf(stderr, "usage: test_pbm_state [--show N] [--no-snap] [--scans-only] pbm_events.txt\n");
	exit(2);
}

int
main(int argc, char **argv)
{
	const char *path = NULL;
	bool		no_snap = false;

	trace_x = (getenv("T1_TRACE_X") != NULL);
	FILE	   *f;
	char	   *line = NULL;
	size_t		cap = 0;
	ssize_t		len;
	Ev		   *evs = NULL;
	long		nev = 0,
				capev = 0;
	Snap	   *snaps = NULL;
	long		nsnap = 0,
				capsnap = 0;
	Snap	   *cur = NULL;
	int			cfg_nbuf = 0,
				cfg_use_freq = 1,
				cfg_use_idx = 1,
				cfg_nc = 0;
	bool		have_cfg = false;
	long		next_snap = 0;
	long		unsorted = 0;
	bool		all_equal = true;
	off_t		pos = 0;
	long		n_incomplete = 0;

	for (int i = 1; i < argc; i++)
	{
		if (strcmp(argv[i], "--no-snap") == 0)
			no_snap = true;
		else if (strcmp(argv[i], "--scans-only") == 0)
			scans_only = true;
		else if (strcmp(argv[i], "--show") == 0 && i + 1 < argc)
			max_show = atol(argv[++i]);
		else if (argv[i][0] != '-')
			path = argv[i];
		else
			usage();
	}
	if (path == NULL)
		usage();

	f = fopen(path, "r");
	if (f == NULL)
	{
		perror(path);
		return 2;
	}

	while ((len = getline(&line, &cap, f)) > 0)
	{
		pos += len;
		if (line[len - 1] == '\n')
			line[--len] = '\0';

		if (cur != NULL)
		{
			if (strncmp(line, "ENDSNAP", 7) == 0)
			{
				cur->complete = true;
				cur = NULL;
			}
			continue;
		}
		if (strncmp(line, "CFG ", 4) == 0)
		{
			if (!have_cfg)
			{
				sscanf(line, "CFG nbuf=%d use_freq=%d use_idx=%d nc=%d", &cfg_nbuf, &cfg_use_freq,
					   &cfg_use_idx, &cfg_nc);
				have_cfg = true;
			}
			continue;
		}
		if (strncmp(line, "SNAP ", 5) == 0)
		{
			if (nsnap >= capsnap)
			{
				capsnap = capsnap ? capsnap * 2 : 64;
				snaps = realloc(snaps, sizeof(Snap) * capsnap);
			}
			cur = &snaps[nsnap++];
			memset(cur, 0, sizeof(*cur));
			cur->seq = strtoull(line + strlen("SNAP seq="), NULL, 10);
			cur->quiet = (strstr(line, " q=1") != NULL);
			cur->off = pos;
			continue;
		}
		if (strncmp(line, "E ", 2) == 0)
		{
			Ev		   *e;
			char	   *p = line + 2;
			char	   *end;

			if (nev >= capev)
			{
				capev = capev ? capev * 2 : 4096;
				evs = realloc(evs, sizeof(Ev) * capev);
			}
			e = &evs[nev++];
			memset(e, 0, sizeof(*e));
			e->seq = strtoull(p, &end, 10);
			p = end + 1;
			{
				char	   *sp = strchr(p, ' ');

				memcpy(e->kind, p, sp - p);
				p = sp + 1;
			}
			/* t=a,b,c */
			p += 2;
			if (*p == '-')
				p++;
			else
			{
				for (;;)
				{
					if (strncmp(p, "LOST", 4) == 0)
					{
						while (*p && *p != ' ')
							p++;
						break;
					}
					e->t[e->nt++] = strtoull(p, &end, 10);
					p = end;
					if (*p == ',')
						p++;
					else
						break;
				}
			}
			p++;				/* space */
			p += 4;				/* pid= */
			e->pid = (int) strtol(p, &end, 10);
			p = end + 1;
			e->rest = strdup(p);
			continue;
		}
	}
	if (cur != NULL)
		cur->complete = false;
	for (long i = 0; i < nsnap; i++)
		if (!snaps[i].complete)
			n_incomplete++;

	for (long i = 1; i < nev; i++)
		if (evs[i].seq < evs[i - 1].seq)
			unsorted++;
	qsort(evs, nev, sizeof(Ev), cmp_ev);
	qsort(snaps, nsnap, sizeof(Snap), cmp_snap);

	if (!have_cfg)
	{
		fprintf(stderr, "no CFG line in %s\n", path);
		return 2;
	}

	/* the original, initialized like the server */
	NBuffers = cfg_nbuf;
	pbm_evict_use_freq = cfg_use_freq;
	pbm_evict_use_idx_scan = cfg_use_idx;
	pbm_idx_scan_num_counts = cfg_nc;
	MainLWLockArray = palloc(sizeof(LWLockPadded) * 128);
	BufferDescriptors = palloc(sizeof(BufferDescPadded) * NBuffers);
	buf_valid = calloc(NBuffers, sizeof(bool));
	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *b = GetBufferDescriptor(i);

		b->buf_id = i;
		b->tag.blockNum = InvalidBlockNumber;
		b->pbm_bgroup_next = FREENEXT_NOT_IN_LIST;
		b->pbm_bgroup_prev = FREENEXT_NOT_IN_LIST;
	}
	clk_live = false;
	InitPBM();

	printf("T1 replay: %ld events, %ld snapshots, NBuffers=%d (use_freq=%d use_idx_scan=%d num_counts=%d)\n",
		   nev, nsnap, NBuffers, cfg_use_freq, cfg_use_idx, cfg_nc);
	if (unsorted)
		printf("  note: %ld events were out of order in the file (sorted by seq)\n", unsorted);

	for (long i = 0; i < nev; i++)
	{
		apply_event(&evs[i]);

		/*
		 * A snapshot with sequence number n is the state after the event n (the
		 * port wrote it right after that event, or after the next one that is
		 * safe for it: then n is the last event before the write).
		 */
		while (!no_snap && next_snap < nsnap &&
			   snaps[next_snap].seq < (i + 1 < nev ? evs[i + 1].seq : UINT64_MAX))
		{
			Snap	   *s = &snaps[next_snap];
			Lines		orig = {NULL, 0, 0};
			bool		ok;
			Lines		portl = {NULL, 0, 0};

			if (!s->complete)
			{
				next_snap++;
				continue;
			}
			fseeko(f, s->off, SEEK_SET);
			while ((len = getline(&line, &cap, f)) > 0)
			{
				if (line[len - 1] == '\n')
					line[--len] = '\0';
				if (strncmp(line, "ENDSNAP", 7) == 0)
					break;
				lines_push(&portl, strdup(line));
			}
			dump_orig(&orig);
			ok = compare_snapshot(s->seq, &portl, &orig, s->quiet);
			lines_free(&portl);
			if (s->quiet)
			{
				n_quiet++;
				if (!ok)
					n_quiet_bad++;
			}
			n_snaps++;
			if (!ok)
			{
				n_snaps_bad++;
				all_equal = false;
				if (first_bad_seq == 0)
					first_bad_seq = s->seq;
			}
			lines_free(&orig);
			next_snap++;
		}
	}

	printf("\nEvents replayed by kind:\n");
	for (int i = 0; i < N_KINDS - 1; i++)
		if (n_ev_by_kind[i] > 0)
			printf("  %-3s %ld\n", event_names[i], n_ev_by_kind[i]);
	printf("\nSnapshots compared: %ld (%ld at quiet points, %ld of those with a difference), with a difference: %ld\n", n_snaps, n_quiet,
		   n_quiet_bad, n_snaps_bad);
	if (masked_lines)
		printf("lines with the parallel scans' blocks scanned / allocated / scan lists masked (snapshots with participants running): %ld\n", masked_lines);
	if (n_incomplete)
		printf("snapshots cut off at the end of the file (not compared): %ld\n", n_incomplete);
	if (first_bad_seq)
		printf("first snapshot with a difference: after event %" PRIu64 "\n", first_bad_seq);
	printf("\n%-18s %12s %10s %10s %10s\n", "section", "lines", "differ", "only port", "only orig");
	for (int i = 0; i < N_SECTIONS; i++)
		printf("%-18s %12ld %10ld %10ld %10ld\n", sections[i].name, sections[i].compared,
			   sections[i].differ, sections[i].only_port, sections[i].only_orig);

	printf("\nEntries of the original that were not compared (explained by a recorded cause):\n");
	printf("  E1 (abort cleanup, only in the port): scans %ld, list elements %ld (counted at each snapshot)\n",
		   excl_e1_scans, excl_e1_elems);
	printf("  C7 (mid-table scan removed whole, only in the port): leftover elements in the original %ld\n",
		   excl_c7_elems);
	printf("  bitmap scans whose entry the original keeps after the end of the scan: %ld entries, %d scans\n",
		   excl_bm_leak, orig_bm_leak.n);
	printf("  groups with no scan and no buffer (empty entries of the map): %ld\n", excl_empty_groups);
	printf("  UNEXPLAINED leftover list elements of the original: %ld\n", excl_unexplained_orphans);
	printf("\nHarness checks:\n");
	printf("  events where the port recorded more clock readings than the original made: %ld\n",
		   n_clock_fewer);
	printf("  clock readings the original made beyond those recorded: %ld\n", clk_overrun);
	printf("  reports that the original's own filter would not have made: %ld\n", n_filter_mismatch);
	printf("  scans registered by the port and not by the original: %ld\n", n_not_registered_orig);
	printf("  scan ids that differ: %ld\n", n_idmismatch);
	printf("  immediate checks of values recorded after an event: %ld, different: %ld\n", n_ck, n_ck_bad);
	printf("    by event: SP %ld/%ld  BP %ld/%ld  PP(leader) %ld/%ld  UN(initial speed) %ld/%ld   (different/checked)\n",
		   ck_kind_bad[0], ck_kind_n[0], ck_kind_bad[1], ck_kind_n[1], ck_kind_bad[2], ck_kind_n[2], ck_kind_bad[3], ck_kind_n[3]);
	(void) n_clock_more;

	return (all_equal && excl_unexplained_orphans == 0) ? 0 : 1;
}
