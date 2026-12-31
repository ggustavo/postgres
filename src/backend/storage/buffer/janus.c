/*-------------------------------------------------------------------------
 *
 * janus.c
 *	  JANUS, the buffer replacement policy (Janus0.37).
 *
 *	  Extends Janus0.34 with live + ghost exposure sampling (0.35), chunk
 *	  admission up to 128 blocks, atomic cleaner victim hints published only
 *	  after SyncOneBuffer completes with 1-batch adaptive anticipation (0.36),
 *	  and cumulative adaptive sequential-vs-random read cost ratio.
 *
 * The page that leaves is the one that, going by what happened to the pages like it,
 * is used again least often for the time that it waits.
 *
 * What is stored
 *
 *	- JanusPages: 4 bytes per buffer: the period of the last use of its page, the
 *	  number of uses (to 15), and the row of counters: the table, and whether only
 *	  scans read the page.  A period is 1/64 of the pool in pages that come in.
 *	- JanusRows: per row, per number of uses (1, 2-3, 4-9, 10+) and per idle time (0,
 *	  1, 2-3, 4-7, ... periods), two numbers: how long pages waited like that, and
 *	  how many of them were used again.  JanusWorth is what they say that a page of the
 *	  row is worth: its uses to come divided by the time waited for them.
 *	- JanusGone: the last pages that left, by hash: when one comes back, it is a use
 *	  too.  Of those read in sequence, one in 16 speaks for the others, and counts as
 *	  16: the scans would wipe out the memory of all the rest.
 *	- The bitmaps of the table scans (janus_scan.c), a bit per block group that each
 *	  one passed, and JanusInPool, a bit per block that may be in the pool.
 *
 * Who leaves
 *
 *	Of 16 neighbours in JanusPages, a cache line, the one worth the least.  If it is
 *	not below the average of the last victims, 16 more, up to 64.  A page that will be
 *	read again in sequence is worth 16 times less: it comes with 15 others in a
 *	request, and before it is asked for.  Before that search, a block group that all
 *	the running scans of its table passed leaves whole; if they have bitmaps, only if
 *	it is worth less than the page of a search, for other processes ask for pages like
 *	those by themselves.  The page of a scan takes along the 16 blocks around it, that
 *	one read request brings back.  A page of a scan that is worth no more than the
 *	last victims, and those of VACUUM and of bulk loads, stay in their ring.
 *
 * Who writes
 *
 *	The background writer goes ahead of the search, over the same buffers, and writes
 *	the ones that it will choose.
 *
 * Shared state and its locks
 *
 *	- The page of a buffer and the one that left are one atomic each.  Who uses a page
 *	  replaces it with a compare-and-swap, and gives up if somebody else did it first:
 *	  that use counted.
 *	- The period, the hand and the two maps of bits are atomics too.  The level and the
 *	  speed are averages: a change that gets lost does no harm.
 *	- A flag per row of counters.  Who teaches does not wait for it, and loses that
 *	  lesson if it is taken, so a hit never waits here.  What is computed from the
 *	  counters is read without it, one float at a time.
 *	- A spinlock for the group that is leaving, to take one of its pages, and another
 *	  one for the buffers without a page; for some loads and stores each.
 *	- The background writer says in an atomic that it sleeps.  Who wakes it up takes
 *	  that back, so it is waked up once.
 *
 * No lock is taken with another one of these held, nor with a buffer header locked.
 * To know if a page of a group is in the pool, its mapping lock is taken, shared, with
 * no other one held.
 *
 * What a search reads of a page that is not pinned may be of two pages, one after the
 * other: an estimate that is wrong once.  The victim is any page that nobody uses.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>
#include <time.h>

#include "common/hashfn.h"
#include "miscadmin.h"
#include "port/pg_bitutils.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/janus.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "storage/subsystems.h"

#define JANUS_ROWS			(2 * JANUS_TABLES)
#define JANUS_USES			4		/* classes of them */
#define JANUS_AGES			12
#define JANUS_MAX_USES		15
#define JANUS_PERIODS		64		/* in one pool of pages that come in */
#define JANUS_LINE			16		/* buffers in a cache line of JanusPages */
#define JANUS_MAX_LINES		4
#define JANUS_RUN			16		/* blocks of a read request, that leave together */
#define JANUS_RUN_MASK		UINT64CONST(0xFFFF)
#define JANUS_LESSONS		512		/* between two computations of a row */
#define JANUS_BASE_CAP		512		/* pages that waited at 16384 buffers (NBuffers / 32) */
#define JANUS_MIN_CAP		256		/* floor on base_cap for pools below 64 MB */
#define JANUS_SAMPLE_TICKS	16		/* scattered cache lines sampled per period (minimum) */
#define JANUS_RECOMP_PERIODS 4		/* max periods before recomputing a row with new samples */
#define JANUS_FEW			16		/* that count little beside those of the table */
#define JANUS_LEVEL_KEEP	64		/* the level follows the last 64 victims */
#define JANUS_TIME_KEEP		0.75f	/* of the speed, each period */
#define JANUS_SOONEST		0.02f	/* periods until a scan comes, at least */
#define JANUS_CHEAPER		16		/* times, to read a page in sequence than by itself: a request */
#define JANUS_SAMPLE		16		/* one of so many pages read in sequence is remembered */
#define JANUS_WAKE			12		/* lines ahead of the search that wake the background writer */
#define JANUS_HINT_SLOTS	128		/* power of 2 >= 2 * JANUS_CLEAN for cleaner victim reuse */
#define JANUS_QUIET			16		/* times that it finds nothing to write, and it sleeps on */
#ifndef JANUS_TRIES					/* the simulator has a single one */
#define JANUS_TRIES			16		/* searches for a page not in use, before the clock sweep */
#endif

StaticAssertDecl(JANUS_ROWS < 255, "a row is a byte, and 255 is none");
StaticAssertDecl(JANUS_TABLES <= 64, "the tables with scans are the bits of a word");

/* the page of a buffer, or one that left */
typedef union JanusPage
{
	uint32		all;
	struct
	{
		uint16		last;		/* period of the last use */
		uint8		uses,
					row;
	};
} JanusPage;

StaticAssertDecl(sizeof(JanusPage) == sizeof(uint32), "a JanusPage is one atomic");
StaticAssertDecl(JANUS_RUN_MASK == (UINT64CONST(1) << JANUS_RUN) - 1, "a bit per page of a run");

typedef struct JanusRow
{
	pg_atomic_flag busy;		/* of all that follows */
	uint32		lessons;
	uint32		last_comp;
	float		waited[JANUS_USES][JANUS_AGES],
				back[JANUS_USES][JANUS_AGES];
	char		pad[PG_CACHE_LINE_SIZE - 3 * sizeof(uint32)];
} JanusRow;

/* uses per period of waiting, read much more than written */
typedef float JanusWorths[JANUS_USES][JANUS_AGES];

/* a block group that leaves, one page for each victim */
typedef struct JanusGroup
{
	RelFileLocator rlocator;
	uint32		place,			/* of the table, */
				starts,			/* and how many scans had started there */
				group;
	uint64		left[JANUS_GROUP_WORDS];	/* a bit per page still to look at */
} JanusGroup;

/* the pages of a group that leave together: as many as one read request brings back */
typedef struct JanusRun
{
	RelFileLocator rlocator;
	uint32		place,			/* of the table, */
				starts;			/* and how many scans had started there */
	BlockNumber start;
	int			n;
	int32		buf[JANUS_RUN];
	uint8		offset[JANUS_RUN];	/* of its block, from start */
} JanusRun;

typedef struct JanusShared
{
	/* read for each hit, written 64 times while the pool is replaced */
	pg_atomic_uint32 period;
	pg_atomic_uint32 speed;		/* periods per nanosecond, a float */
	pg_atomic_uint64 period_start;	/* ns */
	char		pad1[PG_CACHE_LINE_SIZE];

	/* written for each load */
	pg_atomic_uint64 loads;		/* pages that came in, and buffers given to rings */
	pg_atomic_uint32 sample_pool;
	pg_atomic_uint32 sample_gone;
	pg_atomic_uint64 io_ns[2];		/* cumulative read ns: [0]=NORMAL, [1]=BULKREAD */
	pg_atomic_uint64 io_blks[2];	/* cumulative read blocks: [0]=NORMAL, [1]=BULKREAD */
	pg_atomic_uint32 seq_cost;		/* bulk_rate / norm_rate, clamped [1/256, 1] */
	char		pad2[PG_CACHE_LINE_SIZE];

	/* written for each victim */
	pg_atomic_uint64 hand;		/* lines that the searches took; it goes round the pool */
	pg_atomic_uint32 level;		/* average worth of the last victims, a float */
	char		pad3[PG_CACHE_LINE_SIZE];

	/* the background writer */
	pg_atomic_uint64 cleaned;	/* it looked at the lines before this one */
	pg_atomic_uint32 cleaner;	/* its number, if it sleeps */
	pg_atomic_uint32 quiet;		/* times on end that it found nothing to write */
	pg_atomic_uint32 cleaner_boost; /* 1: double ahead/wake for the next batch */
	pg_atomic_uint32 pending_dirty; /* buf_id + 1, or 0 */
	pg_atomic_uint64 hints[JANUS_HINT_SLOTS];
	char		pad4[PG_CACHE_LINE_SIZE];

	slock_t		leaving_lock;
	pg_atomic_uint32 is_leaving;	/* there is a group */
	JanusGroup	leaving;
	char		pad5[PG_CACHE_LINE_SIZE];

	/* the buffers without a page, a stack */
	slock_t		empty_lock;
	pg_atomic_uint32 nempty;
	char		pad6[PG_CACHE_LINE_SIZE];
} JanusShared;

static JanusShared *janus = NULL;
pg_atomic_uint32 *JanusPages = NULL;
static JanusRow *JanusRows = NULL;
static JanusWorths *JanusWorth = NULL;
static pg_atomic_uint64 *JanusGone = NULL;	/* hash << 32 | JanusPage; 0: none */
static pg_atomic_uint64 *JanusInPool = NULL;	/* a bit per block; no tag, so with
												 * mistakes */
static int32 *JanusEmptyIds = NULL;
static bool *JanusIsEmpty = NULL;	/* it is in the stack */

/* what is left for the next victims of this process */
static JanusRun JanusRunning;

/* what a process knows of the page that it is loading */
typedef struct JanusAdmission
{
	bool		valid;
	RelFileLocator rlocator;
	ForkNumber	fork;
	BlockNumber last_block;
	uint32		starts;
	bool		stay;
} JanusAdmission;

static struct
{
	bool		in_ring;		/* it only passes by a ring */
	JanusPage	coming;
	JanusAdmission adm;
}			process;

/* the result of a search */
typedef struct JanusWorst
{
	bool		searched;
	int32		buf;			/* -1: all in use */
	float		worth;
	bool		was_cleaned;
	bool		is_dirty;
} JanusWorst;

typedef struct JanusSearchMeta
{
	uint64		start;
	uint32		lines;
	uint32		k;
	uint32		j;
} JanusSearchMeta;

/*-------------------------------------------------------------------------
 * Shared memory
 *-------------------------------------------------------------------------
 */
static void JanusShmemRequest(void *arg);
static void JanusShmemInit(void *arg);
static void janus_compute(uint32 row);

const ShmemCallbacks JanusShmemCallbacks = {
	.request_fn = JanusShmemRequest,
	.init_fn = JanusShmemInit,
};

/* places for the pages that left, and words of the map: a power of 2 */
static inline uint32
janus_places(void)
{
	return pg_nextpower2_32(NBuffers);
}

static inline uint32
janus_lines(void)
{
	return (NBuffers + JANUS_LINE - 1) / JANUS_LINE;
}

static void
JanusShmemRequest(void *arg)
{
	ShmemRequestStruct(.name = "JANUS State",
					   .size = sizeof(JanusShared),
					   .ptr = (void **) &janus);
	ShmemRequestStruct(.name = "JANUS Pages",
					   .size = NBuffers * sizeof(pg_atomic_uint32),
					   .ptr = (void **) &JanusPages);
	ShmemRequestStruct(.name = "JANUS Counters",
					   .size = JANUS_ROWS * sizeof(JanusRow),
					   .ptr = (void **) &JanusRows);
	ShmemRequestStruct(.name = "JANUS Worth",
					   .size = JANUS_ROWS * sizeof(JanusWorths),
					   .ptr = (void **) &JanusWorth);
	ShmemRequestStruct(.name = "JANUS Pages Gone",
					   .size = janus_places() * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusGone);
	ShmemRequestStruct(.name = "JANUS Block Map",
					   .size = janus_places() * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusInPool);
	ShmemRequestStruct(.name = "JANUS Empty Buffers",
					   .size = NBuffers * sizeof(int32),
					   .ptr = (void **) &JanusEmptyIds);
	ShmemRequestStruct(.name = "JANUS Empty Marks",
					   .size = NBuffers * sizeof(bool),
					   .ptr = (void **) &JanusIsEmpty);
}

static void
JanusShmemInit(void *arg)
{
	memset(janus, 0, sizeof(*janus));
	pg_atomic_init_u32(&janus->period, 0);
	pg_atomic_init_u32(&janus->speed, 0);
	pg_atomic_init_u64(&janus->period_start, janus_clock_ns());
	pg_atomic_init_u64(&janus->loads, 0);
	pg_atomic_init_u32(&janus->sample_pool, 0);
	pg_atomic_init_u32(&janus->sample_gone, 0);
	pg_atomic_init_u64(&janus->io_ns[0], 0);
	pg_atomic_init_u64(&janus->io_ns[1], 0);
	pg_atomic_init_u64(&janus->io_blks[0], 0);
	pg_atomic_init_u64(&janus->io_blks[1], 0);
	{
		const float init_cost = 1.0f / JANUS_CHEAPER;
		uint32		bits;

		memcpy(&bits, &init_cost, sizeof(bits));
		pg_atomic_init_u32(&janus->seq_cost, bits);
	}
	pg_atomic_init_u64(&janus->hand, 0);
	pg_atomic_init_u32(&janus->level, 0);
	pg_atomic_init_u64(&janus->cleaned, 0);
	pg_atomic_init_u32(&janus->cleaner, (uint32) INVALID_PROC_NUMBER);
	pg_atomic_init_u32(&janus->quiet, 0);
	pg_atomic_init_u32(&janus->cleaner_boost, 0);
	pg_atomic_init_u32(&janus->pending_dirty, 0);
	for (uint32 i = 0; i < JANUS_HINT_SLOTS; i++)
		pg_atomic_init_u64(&janus->hints[i], 0);
	SpinLockInit(&janus->leaving_lock);
	pg_atomic_init_u32(&janus->is_leaving, 0);

	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&JanusPages[i], JANUS_NO_PAGE);
	for (uint32 i = 0; i < janus_places(); i++)
	{
		pg_atomic_init_u64(&JanusGone[i], 0);
		pg_atomic_init_u64(&JanusInPool[i], 0);
	}
	memset(JanusRows, 0, JANUS_ROWS * sizeof(JanusRow));
	for (uint32 row = 0; row < JANUS_ROWS; row++)
	{
		pg_atomic_init_flag(&JanusRows[row].busy);
		janus_compute(row);
	}

	/* all the buffers start empty, and buffer 0 is the first one used */
	SpinLockInit(&janus->empty_lock);
	pg_atomic_init_u32(&janus->nempty, 0);
	memset(JanusIsEmpty, 0, NBuffers * sizeof(bool));
	for (int i = NBuffers - 1; i >= 0; i--)
		janus_empty_push(i);
}

/*-------------------------------------------------------------------------
 * The time
 *-------------------------------------------------------------------------
 */

/* instr_time may count ticks that each process turns into time by its own scale */
uint64
janus_clock_ns(void)
{
	struct timespec now;

	clock_gettime(CLOCK_MONOTONIC, &now);
	return UINT64CONST(1000000000) * now.tv_sec + now.tv_nsec;
}

static inline float
janus_float(pg_atomic_uint32 *p)
{
	const uint32 bits = pg_atomic_read_u32(p);
	float		f;

	memcpy(&f, &bits, sizeof(f));
	return f;
}

static inline void
janus_set_float(pg_atomic_uint32 *p, float f)
{
	uint32		bits;

	memcpy(&bits, &f, sizeof(bits));
	pg_atomic_write_u32(p, bits);
}

static inline uint32
janus_idle(JanusPage p)
{
	const uint32 idle = (uint16) (pg_atomic_read_u32(&janus->period) - p.last);

	return idle < 0xFF00 ? idle : 0;
}

static inline uint32 janus_uses(JanusPage p);
static inline uint32 janus_age(uint32 idle);
static inline uint32 janus_speaks_for(JanusPage p);

/* sample one scattered cache line of JanusPages and JanusGone for exposure accounting */
static void
janus_observe(uint64 k_eff)
{
	const uint32 g_places = janus_places(),
				nlines = janus_lines(),
				glines = Max(g_places / JANUS_LINE, 1),
				sp = pg_atomic_fetch_add_u32(&janus->sample_pool, 1),
				sg = pg_atomic_fetch_add_u32(&janus->sample_gone, 1),
				bl = (uint32) (((uint64) sp * UINT64CONST(0x9E3779B9)) % nlines),
				gl = (uint32) (((uint64) sg * UINT64CONST(0x9E3779B9)) % glines);
	const float samples = (float) k_eff * (float) JANUS_LINE,
				wt_pool = (float) NBuffers / samples,
				wt_gone = (float) g_places / samples;

	JanusRow   *held_row = NULL;
	uint32		held_idx = JANUS_ROWS;

	for (uint32 i = 0; i < JANUS_LINE; i++)
	{
		const uint32 bi = (bl * JANUS_LINE + i) % NBuffers,
					gi = (gl * JANUS_LINE + i) & (g_places - 1);
		const JanusPage p = {.all = pg_atomic_read_u32(&JanusPages[bi])};
		const uint64 gval = pg_atomic_read_u64(&JanusGone[gi]);

		if (p.all != JANUS_NO_PAGE && p.row < JANUS_ROWS)
		{
			if (p.row != held_idx)
			{
				if (held_row != NULL)
				{
					pg_atomic_clear_flag(&held_row->busy);
					held_row = NULL;
					held_idx = JANUS_ROWS;
				}
				if (pg_atomic_test_set_flag(&JanusRows[p.row].busy))
				{
					held_row = &JanusRows[p.row];
					held_idx = p.row;
				}
			}
			if (held_row != NULL && held_idx == p.row)
			{
				held_row->waited[janus_uses(p)][janus_age(janus_idle(p))] += wt_pool;
				held_row->lessons++;
			}
		}
		if (gval != 0)
		{
			const JanusPage gp = {.all = (uint32) gval};

			if (gp.row < JANUS_ROWS)
			{
				if (gp.row != held_idx)
				{
					if (held_row != NULL)
					{
						pg_atomic_clear_flag(&held_row->busy);
						held_row = NULL;
						held_idx = JANUS_ROWS;
					}
					if (pg_atomic_test_set_flag(&JanusRows[gp.row].busy))
					{
						held_row = &JanusRows[gp.row];
						held_idx = gp.row;
					}
				}
				if (held_row != NULL && held_idx == gp.row)
				{
					held_row->waited[janus_uses(gp)][janus_age(janus_idle(gp))] += wt_gone * (float) janus_speaks_for(gp);
					held_row->lessons++;
				}
			}
		}
	}
	if (held_row != NULL)
		pg_atomic_clear_flag(&held_row->busy);
}

/* a buffer is given to another page; one process of many comes to the next period */
static void
janus_tick(void)
{
	const uint64 loads = pg_atomic_add_fetch_u64(&janus->loads, 1);
	const uint64 p_loads = Max((uint64) NBuffers / JANUS_PERIODS, 1);
	const uint64 step = Min(Max(p_loads / JANUS_SAMPLE_TICKS, 1), JANUS_LINE);

	if (loads % step == 0)
		janus_observe(Max(p_loads / step, 1));

	if (loads % p_loads == 0)
	{
		const uint64 now = janus_clock_ns(),
					start = pg_atomic_exchange_u64(&janus->period_start, now);
		const float before = janus_float(&janus->speed),
					speed = 1 / (float) ((now > start ? now - start : 0) + 1);
		const uint32 period = pg_atomic_read_u32(&janus->period);

		janus_set_float(&janus->speed, before != 0 ?
						JANUS_TIME_KEEP * before + (1 - JANUS_TIME_KEEP) * speed : speed);
		for (uint32 row = 0; row < JANUS_ROWS; row++)
		{
			JanusRow   *r = &JanusRows[row];

			if (pg_atomic_test_set_flag(&r->busy))
			{
				if (r->lessons > 0 &&
					(r->lessons >= JANUS_LESSONS ||
					 (uint32) (period - r->last_comp) >= JANUS_RECOMP_PERIODS))
					janus_compute(row);
				pg_atomic_clear_flag(&r->busy);
			}
		}
		pg_atomic_fetch_add_u32(&janus->period, 1);
	}
}

/*-------------------------------------------------------------------------
 * The counters
 *-------------------------------------------------------------------------
 */

/* the class of an idle time, and the first period of a class */
static inline uint32
janus_age(uint32 idle)
{
	return idle == 0 ? 0 : Min(pg_leftmost_one_pos32(idle) + 1, JANUS_AGES - 1);
}

static inline uint32
janus_age_start(uint32 age)
{
	return age == 0 ? 0 : 1u << (age - 1);
}

static inline uint32
janus_uses(JanusPage p)
{
	return p.uses < 2 ? 0 : p.uses < 4 ? 1 : p.uses < 10 ? 2 : 3;
}

static float
janus_age_length(uint32 a)
{
	return (float) (janus_age_start(a + 1) - janus_age_start(a));
}

/*
 * What a page is worth: the uses divided by the time waited for them, from its idle
 * time to the later one where that is best.  Each idle time has its own rate of uses, and
 * forgets only when it learns: a page used again at once says nothing of those that wait
 * for long.  With few lessons, it is the rate of the table; with none, one use in ten
 * times that idle time.  The caller has the flag of the row.
 */
static void
janus_compute(uint32 row)
{
	JanusRow   *r = &JanusRows[row];
	float		table[JANUS_AGES];

	for (uint32 a = 0; a < JANUS_AGES; a++)
	{
		float		back = 0.1f,
					waited = (float) janus_age_start(a + 1);

		for (uint32 u = 0; u < JANUS_USES; u++)
		{
			back += r->back[u][a];
			waited += r->waited[u][a];
		}
		table[a] = back / waited;
	}
	for (uint32 u = 0; u < JANUS_USES; u++)
	{
		float		used[JANUS_AGES];	/* of the pages that wait this long, before they wait longer */

		for (uint32 a = 0; a < JANUS_AGES; a++)
		{
			const float few = JANUS_FEW * janus_age_length(a),
						rate = (r->back[u][a] + few * table[a]) / (r->waited[u][a] + few);

			used[a] = 1 - expf(-rate * janus_age_length(a));
		}
		for (uint32 a = 0; a < JANUS_AGES; a++)
		{
			float		back = 0,
						waited = 0,
						left = 1,
						best = 0;

			for (uint32 b = a; b < JANUS_AGES; b++)
			{
				/* those that are used wait half of it */
				back += left * used[b];
				waited += left * janus_age_length(b) * (1 - used[b] / 2);
				left *= 1 - used[b];
				best = Max(best, back / waited);
			}
			JanusWorth[row][u][a] = best;
		}
		{
			const float base_cap = Max((float) JANUS_BASE_CAP * (float) NBuffers / 16384.0f,
									   (float) JANUS_MIN_CAP);

			for (uint32 a = 0; a < JANUS_AGES; a++)
			{
				const float cap = base_cap * janus_age_length(a);

				if (r->waited[u][a] > cap)
				{
					const float scale = cap / r->waited[u][a];

					r->waited[u][a] = cap;
					r->back[u][a] *= scale;
				}
			}
		}
	}
	r->lessons = 0;
	r->last_comp = pg_atomic_read_u32(&janus->period);
}

/* so many pages like this one waited until now, and are used again */
static void
janus_learn(JanusPage p, bool used, uint32 pages)
{
	JanusRow   *r = &JanusRows[p.row];
	const uint32 u = janus_uses(p),
				waited = janus_idle(p),
				last = janus_age(waited);

	if (!used || p.row >= JANUS_ROWS)
		return;
	if (!pg_atomic_test_set_flag(&r->busy))
		return;
	r->back[u][last] += (float) pages;
	if ((r->lessons += pages) >= JANUS_LESSONS)
		janus_compute(p.row);
	pg_atomic_clear_flag(&r->busy);
}

/*
 * The page after one use more.  One that some process asks for by itself is not only
 * of the scans any more.
 */
static inline JanusPage
janus_used(JanusPage p, bool scan)
{
	p.last = (uint16) pg_atomic_read_u32(&janus->period);
	p.uses = Min(p.uses + 1, JANUS_MAX_USES);
	if (!scan)
		p.row &= ~1;
	return p;
}

static inline JanusPage
janus_first_use(const BufferTag *tag, bool scan)
{
	return (JanusPage) {
		.last = (uint16) pg_atomic_read_u32(&janus->period),
		.uses = 1,
		.row = janus_table_place(tag->relNumber) * 2 + scan
	};
}

/*-------------------------------------------------------------------------
 * The pages that left
 *-------------------------------------------------------------------------
 */
uint32
janus_table_place(RelFileNumber relnumber)
{
	return murmurhash32(relnumber) % JANUS_TABLES;
}

static inline uint64
janus_hash_page(const BufferTag *tag)
{
	uint64		h = ((uint64) tag->relNumber << 32 | tag->blockNum) * UINT64CONST(0x9E3779B97F4A7C15);

	h = (h ^ h >> 32 ^ (uint64) tag->forkNum << 60 ^ tag->dbOid) * UINT64CONST(0xBF58476D1CE4E5B9);
	return (h ^ h >> 29) | 1;
}

static inline pg_atomic_uint64 *
janus_gone_place(uint64 hash)
{
	return &JanusGone[hash >> 20 & (janus_places() - 1)];
}

/* the other bits of the hash, and those of the place where they are many; never 0 */
static inline uint32
janus_gone_tag(uint64 hash)
{
	return ((uint32) (hash >> 32) ^ (uint32) hash << 12) | 1;
}

/* a page read in sequence comes and goes with others: one in so many speaks for them */
static inline uint32
janus_speaks_for(JanusPage p)
{
	return p.row % 2 == 0 || (janus_sequential_places() >> p.row / 2 & 1) == 0 ? 1 : JANUS_SAMPLE;
}

/* the one that was in its place is overwritten; wait exposure is sampled */
static void
janus_remember(uint64 hash, JanusPage p)
{
	if ((hash >> 40) % janus_speaks_for(p) != 0)
		return;
	(void) pg_atomic_exchange_u64(janus_gone_place(hash),
								  (uint64) janus_gone_tag(hash) << 32 | p.all);
}

/* is the page remembered?  Only once: it is in the pool from now on */
static bool
janus_came_back(uint64 hash, JanusPage *p)
{
	pg_atomic_uint64 *place = janus_gone_place(hash);
	uint64		old = pg_atomic_read_u64(place);

	if (old >> 32 != janus_gone_tag(hash) || !pg_atomic_compare_exchange_u64(place, &old, 0))
		return false;
	p->all = (uint32) old;
	return true;
}

/*-------------------------------------------------------------------------
 * What a page is worth
 *-------------------------------------------------------------------------
 */

/* of reading again a page of the scans of this place, 1 being that of a page by itself */
static inline float
janus_cost(uint32 place, uint64 sequential)
{
	return (sequential >> place & 1) != 0 ? janus_float(&janus->seq_cost) : 1.0f;
}

/*
 * Observe real read I/O cost (submission + wait ns and block count) per IOContext so
 * sequential BULKREAD cost reflects the actual SSD/HDD/AIO ratio vs random NORMAL reads.
 * Uses cumulative 64-bit counters for deterministic convergence without EWMA races.
 */
void
janus_on_read_io(int io_context, uint64 ns, uint32 blocks)
{
	static uint64 local_ns[2];
	static uint64 local_blks[2];
	int			idx;

	if (janus == NULL)
		return;
	if (io_context == IOCONTEXT_NORMAL)
		idx = 0;
	else if (io_context == IOCONTEXT_BULKREAD)
		idx = 1;
	else
		return;

	local_ns[idx] += ns;
	local_blks[idx] += blocks;
	if (local_blks[idx] >= 64 || local_ns[idx] >= UINT64CONST(1000000))
	{
		uint64		norm_ns,
					norm_blks,
					bulk_ns,
					bulk_blks;

		(void) pg_atomic_fetch_add_u64(&janus->io_ns[idx], local_ns[idx]);
		if (local_blks[idx] > 0)
			(void) pg_atomic_fetch_add_u64(&janus->io_blks[idx], local_blks[idx]);
		local_ns[idx] = 0;
		local_blks[idx] = 0;

		norm_blks = pg_atomic_read_u64(&janus->io_blks[0]);
		bulk_blks = pg_atomic_read_u64(&janus->io_blks[1]);
		if (norm_blks >= 1024 && bulk_blks >= 4096)
		{
			double		norm_r,
						bulk_r;
			float		ratio;

			norm_ns = pg_atomic_read_u64(&janus->io_ns[0]);
			bulk_ns = pg_atomic_read_u64(&janus->io_ns[1]);
			norm_r = (double) norm_ns / (double) norm_blks;
			bulk_r = (double) bulk_ns / (double) bulk_blks;
			if (norm_r > 0.0 && bulk_r > 0.0)
			{
				ratio = (float) (bulk_r / norm_r);
				ratio = Max(1.0f / 256.0f, Min(ratio, 1.0f));
				janus_set_float(&janus->seq_cost, ratio);
			}
		}
	}
}

/* a running scan will read it: one use in the time until then */
static float
janus_worth_to_scans(const BufferTag *tag, uint32 place, ProcNumber reader)
{
	const RelFileLocator rlocator = BufTagGetRelFileLocator(tag);
	JanusOutlook o;
	float		periods;

	if (tag->forkNum != MAIN_FORKNUM)
		return 0;
	o = janus_scan_outlook(&rlocator, place, tag->blockNum, reader);
	/* one that reads its group now does not count: it has read most of it already */
	if (o.next > PG_INT64_MAX)
		return 0;
	periods = (float) o.next * janus_float(&janus->speed);
	return janus_cost(place, janus_sequential_places()) / Max(periods, JANUS_SOONEST);
}

/* going by the pages like it */
static inline float
janus_worth_so_far(JanusPage p, uint32 idle, uint64 sequential)
{
	const float w = JanusWorth[p.row][janus_uses(p)][janus_age(idle)];

	return p.row % 2 != 0 ? w * janus_cost(p.row / 2, sequential) : w;
}

/* scanned, sequential: the places with running scans, and with no bitmap */
static inline float
janus_worth_lt(int32 buf, JanusPage p, uint64 scanned, uint64 sequential, float best)
{
	const float w = janus_worth_so_far(p, janus_idle(p), sequential);
	float		to_scans;

	if (w >= best || likely((scanned >> (p.row / 2) & 1) == 0))
		return w;
	to_scans = janus_worth_to_scans(&GetBufferDescriptor(buf)->tag, p.row / 2, JANUS_NO_READER);
	return Max(w, to_scans);
}

static inline float
janus_worth(int32 buf, JanusPage p, uint64 scanned, uint64 sequential)
{
	return janus_worth_lt(buf, p, scanned, sequential, INFINITY);
}

static inline JanusPage
janus_page(int32 buf)
{
	return (JanusPage) {.all = pg_atomic_read_u32(&JanusPages[buf])};
}

/*-------------------------------------------------------------------------
 * The search
 *-------------------------------------------------------------------------
 */

/*
 * Of the next 16 buffers, the one worth the least; of 16 more while it is not a bad
 * one.  A page that a ring left goes at once.  Each search takes other buffers, from
 * the hand; the background writer has its own line.
 */
static JanusWorst
janus_search(uint64 *cleaner_line, JanusSearchMeta *meta)
{
	const uint32 all = janus_lines();
	const uint64 scanned = janus_scanned_places(),
				sequential = janus_sequential_places(),
				cleaned = pg_atomic_read_u64(&janus->cleaned);
	const bool	prefer_clean = (cleaner_line == NULL) && (scanned == 0);
	const bool	defer_dirty = (cleaner_line == NULL) &&
		(scanned != 0 || pg_atomic_read_u32(&janus->quiet) >= JANUS_QUIET) &&
		pg_atomic_read_u32(&janus->pending_dirty) == 0;
	const float level = janus_float(&janus->level);
	JanusWorst	worst = {true, -1, INFINITY, false, false};
	int32		rejected = -1;
	float		rw = INFINITY;
	bool		rejected_cleaned = false;
	uint64		start = 0;
	uint32		lines = 0;

	if (meta != NULL)
	{
		meta->start = 0;
		meta->lines = 0;
		meta->k = 0;
		meta->j = 0;
	}
	for (lines = 0;
		 worst.buf < 0 ? lines < all && (rejected < 0 || lines < JANUS_MAX_LINES)
					   : lines < JANUS_MAX_LINES && worst.worth > level;
		 lines++)
	{
		const uint64 line = cleaner_line ? (*cleaner_line)++ : pg_atomic_fetch_add_u64(&janus->hand, 1);
		const int32 from = line % all * JANUS_LINE,
					end = Min(from + JANUS_LINE, NBuffers);

		if (lines == 0)
			start = line;
		for (int32 buf = from; buf < end; buf++)
		{
			const JanusPage p = janus_page(buf);
			const float w = p.all == JANUS_NO_PAGE ? 0 :
				janus_worth_lt(buf, p, scanned, sequential, worst.worth);

			if (w <= worst.worth)
			{
				const uint64 state = pg_atomic_read_u64(&GetBufferDescriptor(buf)->state);
				const bool	is_dirty = (state & BM_DIRTY) != 0;

				if (BUF_STATE_GET_REFCOUNT(state) != 0)
					continue;
				if (w == worst.worth)
				{
					if (!prefer_clean || worst.buf < 0 || is_dirty || !worst.is_dirty)
						continue;
				}
				if (defer_dirty && is_dirty)
				{
					if (w < rw)
					{
						rw = w;
						rejected = buf;
						rejected_cleaned = (line < cleaned);
					}
					continue;
				}
				worst.worth = w;
				worst.buf = buf;
				worst.was_cleaned = (line < cleaned);
				worst.is_dirty = is_dirty;
				if (meta != NULL)
				{
					meta->k = lines;
					meta->j = (uint32) (buf - from);
				}
				if (w == 0)
					break;
			}
		}
		if (worst.buf >= 0 && worst.worth == 0)
		{
			lines++;
			break;
		}
	}
	if (rejected >= 0 && rw < worst.worth)
	{
		if (worst.buf < 0)
		{
			worst.buf = rejected;
			worst.worth = rw;
			worst.was_cleaned = rejected_cleaned;
			worst.is_dirty = true;
		}
		else
		{
			uint32		none = 0;

			(void) pg_atomic_compare_exchange_u32(&janus->pending_dirty, &none, (uint32) rejected + 1);
		}
	}
	if (meta != NULL)
	{
		meta->start = start;
		meta->lines = lines;
	}
	return worst;
}

static inline uint64
janus_pack_hint(uint64 start, uint32 lines, uint32 k, uint32 j, uint32 page_all)
{
	return ((start & UINT64CONST(0x7FFFFF)) << 41) |
		((uint64) (lines & 7) << 38) |
		((uint64) (k & 3) << 36) |
		((uint64) (j & 0xF) << 32) |
		(uint64) page_all;
}

/* try to claim a clean non-scan victim already chosen by the background writer */
static JanusWorst
janus_try_hint(void)
{
	JanusWorst	miss = {false, -1, INFINITY, false, false};
	const uint64 scanned = janus_scanned_places();
	uint64		hand,
				cleaned,
				hint;
	uint32		lines,
				k,
				j,
				page_all,
				all;
	int32		buf;
	JanusPage	p;
	uint64		state;

	if (scanned != 0)
		return miss;
	hand = pg_atomic_read_u64(&janus->hand);
	cleaned = pg_atomic_read_u64(&janus->cleaned);
	if (hand >= cleaned)
		return miss;
	hint = pg_atomic_read_u64(&janus->hints[hand & (JANUS_HINT_SLOTS - 1)]);
	lines = (uint32) ((hint >> 38) & 7);
	if (lines == 0 || lines > JANUS_MAX_LINES ||
		((hint >> 41) & UINT64CONST(0x7FFFFF)) != (hand & UINT64CONST(0x7FFFFF)) ||
		hand + lines > cleaned)
		return miss;
	k = (uint32) ((hint >> 36) & 3);
	j = (uint32) ((hint >> 32) & 0xF);
	page_all = (uint32) hint;
	all = janus_lines();
	buf = (int32) (((hand + k) % all) * JANUS_LINE + j);
	if (buf >= NBuffers)
		return miss;
	p = janus_page(buf);
	if (p.all != page_all || (p.all != JANUS_NO_PAGE && (p.row & 1) != 0))
		return miss;
	state = pg_atomic_read_u64(&GetBufferDescriptor(buf)->state);
	if (BUF_STATE_GET_REFCOUNT(state) != 0 || (state & BM_DIRTY) != 0)
		return miss;
	if (!pg_atomic_compare_exchange_u64(&janus->hand, &hand, hand + lines))
		return miss;
	return (JanusWorst) {
		.searched = true,
		.buf = buf,
		.worth = p.all == JANUS_NO_PAGE ? 0 : janus_worth_so_far(p, janus_idle(p), janus_sequential_places()),
		.was_cleaned = true,
		.is_dirty = false
	};
}

/* search once for a victim; returns what a group has to be below */
static float
janus_limit(JanusWorst *worst)
{
	float		level;

	if (!worst->searched)
	{
		*worst = janus_try_hint();
		if (!worst->searched)
			*worst = janus_search(NULL, NULL);
		if (worst->buf >= 0)
		{
			if (janus_float(&janus->level) == 0)	/* no victim yet */
				janus_set_float(&janus->level, worst->worth);
			/* a page that this process has to write: the background writer is needed */
			if (worst->is_dirty)
			{
				if (pg_atomic_read_u32(&janus->quiet) != 0)
					pg_atomic_write_u32(&janus->quiet, 0);
				if (janus_scanned_places() == 0 && worst->was_cleaned)
					pg_atomic_write_u32(&janus->cleaner_boost, 1);
			}
		}
	}
	level = janus_float(&janus->level);
	return worst->buf >= 0 ? Min(worst->worth, level) : level;
}

/*-------------------------------------------------------------------------
 * Block groups
 *-------------------------------------------------------------------------
 */

/* the 64 blocks around this one that may be in the pool: a hint, with mistakes */
static inline pg_atomic_uint64 *
janus_in_pool(RelFileNumber relnumber, BlockNumber block)
{
	const uint64 h = ((uint64) relnumber << 32 | block / 64) * UINT64CONST(0x9E3779B97F4A7C15);

	return &JanusInPool[(h ^ h >> 29) >> 12 & (janus_places() - 1)];
}

/* the buffer of a page, if it is clean, not in use, and only of the scans, or -1 */
static int32
janus_of_scans(const RelFileLocator *rlocator, BlockNumber block)
{
	BufferTag	tag;
	uint32		hash;
	LWLock	   *lock;
	int32		buf;
	JanusPage	p;
	uint64		state;

	InitBufferTag(&tag, rlocator, MAIN_FORKNUM, block);
	hash = BufTableHashCode(&tag);
	lock = BufMappingPartitionLock(hash);
	LWLockAcquire(lock, LW_SHARED);
	buf = BufTableLookup(&tag, hash);
	LWLockRelease(lock);
	if (buf < 0)
		return -1;
	p = janus_page(buf);
	state = pg_atomic_read_u64(&GetBufferDescriptor(buf)->state);
	return p.all != JANUS_NO_PAGE && p.row % 2 != 0 &&
		BUF_STATE_GET_REFCOUNT(state) == 0 && (state & BM_DIRTY) == 0 ? buf : -1;
}

/* one page of these groups that could leave, and its group; or -1 */
static int32
janus_look_in_groups(const RelFileLocator *rlocator, uint32 first, uint32 ngroups, uint32 *group)
{
	for (*group = first; *group < first + ngroups; (*group)++)
		for (uint32 w = 0; w < JANUS_GROUP_WORDS; w++)
		{
			const BlockNumber start = (*group << JANUS_GROUP_SHIFT) + w * 64;

			for (uint64 left = pg_atomic_read_u64(janus_in_pool(rlocator->relNumber, start));
				 left != 0; left &= left - 1)
			{
				const int32 buf = janus_of_scans(rlocator, start + pg_rightmost_one_pos64(left));

				if (buf >= 0)
					return buf;
			}
		}
	return -1;
}

/*
 * A page of a group that all the scans of this place passed, or -1.  Each group found
 * without pages is not looked at again until another page of it comes in.
 */
static int32
janus_passed_group(uint32 place, RelFileLocator *rlocator, uint32 *group)
{
	JanusPassed passed;
	uint32		bit;

	if (!janus_passed_begin(place, &passed))
		return -1;
	while (janus_passed_next(&passed, &bit))
	{
		int32		buf;

		/* before looking: a page that comes in meanwhile sets it again */
		janus_present_clear(&passed, bit);
		buf = janus_look_in_groups(&passed.rlocator, bit << passed.shift, 1 << passed.shift, group);
		if (buf >= 0)
		{
			janus_present_set(place, &passed.rlocator, *group << JANUS_GROUP_SHIFT);
			*rlocator = passed.rlocator;
			return buf;
		}
	}
	janus_passed_end(&passed);
	return -1;
}

/*
 * The group leaves, one page for each of the next victims.  If another one does
 * already, false.
 */
static bool
janus_group_leaves(const RelFileLocator *rlocator, uint32 place, uint32 group)
{
	JanusGroup	g = {*rlocator, place, janus_scan_starts(place), group};
	bool		done;

	for (uint32 w = 0; w < JANUS_GROUP_WORDS; w++)
		g.left[w] = pg_atomic_read_u64(janus_in_pool(rlocator->relNumber,
													 (group << JANUS_GROUP_SHIFT) + w * 64));
	SpinLockAcquire(&janus->leaving_lock);
	done = pg_atomic_read_u32(&janus->is_leaving) == 0;
	if (done)
	{
		janus->leaving = g;
		pg_atomic_write_u32(&janus->is_leaving, 1);
	}
	SpinLockRelease(&janus->leaving_lock);
	return done;
}

/* takes the next run of the group that is leaving; false if the group is over */
static bool
janus_take_run(JanusGroup *g, uint32 *word, uint64 *run)
{
	bool		saved,
				over = true;

	SpinLockAcquire(&janus->leaving_lock);
	if (pg_atomic_read_u32(&janus->is_leaving) == 0)
	{
		SpinLockRelease(&janus->leaving_lock);
		return false;
	}
	*g = janus->leaving;
	/* a scan that started may want the others */
	saved = g->starts != janus_scan_starts(g->place);
	for (*word = 0; !saved && *word < JANUS_GROUP_WORDS; (*word)++)
		if (g->left[*word] != 0)
		{
			const int	first = pg_rightmost_one_pos64(g->left[*word]) / JANUS_RUN * JANUS_RUN;

			*run = g->left[*word] & JANUS_RUN_MASK << first;
			janus->leaving.left[*word] &= ~*run;
			over = false;
			break;
		}
	if (over)
		pg_atomic_write_u32(&janus->is_leaving, 0);
	SpinLockRelease(&janus->leaving_lock);

	if (saved)
		janus_present_set(g->place, &g->rlocator, g->group << JANUS_GROUP_SHIFT);
	return !over;
}

/* a page of the run that this process has, if it did not change; or -1 */
static int32
janus_next_of_run(void)
{
	if (JanusRunning.n > 0 && JanusRunning.starts != janus_scan_starts(JanusRunning.place))
	{
		JanusRunning.n = 0;
		janus_present_set(JanusRunning.place, &JanusRunning.rlocator, JanusRunning.start);
	}
	while (JanusRunning.n > 0)
	{
		const int	i = --JanusRunning.n;
		const int32 buf = JanusRunning.buf[i];
		BufferDesc *desc = GetBufferDescriptor(buf);
		const JanusPage p = janus_page(buf);
		const uint64 state = pg_atomic_read_u64(&desc->state);

		/* the tag is read without a lock: a wrong victim is only a worse one */
		if (p.all != JANUS_NO_PAGE && p.row % 2 != 0 && desc->tag.forkNum == MAIN_FORKNUM &&
			BUF_STATE_GET_REFCOUNT(state) == 0 && (state & BM_DIRTY) == 0 &&
			desc->tag.blockNum == JanusRunning.start + JanusRunning.offset[i] &&
			BufTagMatchesRelFileLocator(&desc->tag, &JanusRunning.rlocator))
			return buf;
	}
	return -1;
}

/*
 * The pages of a run that may leave, for the next victims of this process.  start is the
 * block of the first bit.
 */
static void
janus_gather_run(const RelFileLocator *rlocator, uint32 place, uint32 starts,
				 BlockNumber start, uint64 run)
{
	JanusRunning.rlocator = *rlocator;
	JanusRunning.place = place;
	JanusRunning.starts = starts;
	JanusRunning.start = start;
	JanusRunning.n = 0;
	/* the last first: they leave from the end of the array */
	for (; run != 0; run &= ~(UINT64CONST(1) << pg_leftmost_one_pos64(run)))
	{
		const int	bit = pg_leftmost_one_pos64(run);
		const int32 buf = janus_of_scans(rlocator, start + bit);

		if (buf >= 0)
		{
			JanusRunning.buf[JanusRunning.n] = buf;
			JanusRunning.offset[JanusRunning.n++] = bit;
		}
	}
}

/*
 * The next page of the group that is leaving, or -1 if it is over.  The process takes a
 * whole run, that one read request brings back, for its next victims: a page that stays
 * alone splits the request in two.
 */
static int32
janus_next_of_group(void)
{
	int32		buf = janus_next_of_run();
	JanusGroup	g;
	uint32		word;
	uint64		run;

	while (buf < 0 && pg_atomic_read_u32(&janus->is_leaving) != 0 && janus_take_run(&g, &word, &run))
	{
		janus_gather_run(&g.rlocator, g.place, g.starts,
						 (g.group << JANUS_GROUP_SHIFT) + word * 64, run);
		buf = janus_next_of_run();
	}
	return buf;
}

/*
 * A page of the group that is leaving, or of a new one, that all the scans passed; or -1.
 * With bitmaps, the group has to be worth less than any other victim.
 */
static int32
janus_from_group(JanusWorst *worst)
{
	for (int tries = 0; tries < JANUS_TRIES + 1; tries++)
	{
		int32		buf = janus_next_of_group(),
					found = -1;
		const uint64 scanned = janus_scanned_places(),
					sequential = janus_sequential_places();
		float		least = INFINITY,
					limit;
		RelFileLocator rlocator = {0};
		uint32		place = 0,
					group = 0;

		if (buf >= 0)
			return buf;
		for (uint64 left = scanned; left != 0; left &= left - 1)
		{
			const uint32 i = pg_rightmost_one_pos64(left);
			RelFileLocator r;
			uint32		g;
			JanusPage	p;
			float		w;

			buf = janus_passed_group(i, &r, &g);
			if (buf < 0)
				continue;
			p = janus_page(buf);
			w = p.all == JANUS_NO_PAGE ? INFINITY : janus_worth(buf, p, scanned, sequential);
			if (w < least)
			{
				least = w;
				found = buf;
				rlocator = r;
				place = i;
				group = g;
			}
		}
		if (found < 0)
			return -1;
		limit = janus_limit(worst);
		if (least > limit && (sequential >> place & 1) == 0)
			return -1;
		if (!janus_group_leaves(&rlocator, place, group))
			return found;		/* another process chose a group meanwhile */
		/* with more groups than one in its bit, it is found again when they leave */
		janus_group_taken(place, &rlocator, group);
		/* a group is many pages: the next one, against another search */
		worst->searched = false;
	}
	return -1;
}

/*-------------------------------------------------------------------------
 * Victims
 *-------------------------------------------------------------------------
 */

/* pin the buffer if nobody else has it pinned; the caller tracks the pin */
static BufferDesc *
janus_pin(int32 buf, uint64 *buf_state)
{
	BufferDesc *desc = GetBufferDescriptor(buf);
	uint64		state = pg_atomic_read_u64(&desc->state);

	while (BUF_STATE_GET_REFCOUNT(state) == 0)
	{
		/* See equivalent code in PinBuffer() */
		if (unlikely(state & BM_LOCKED))
		{
			state = WaitBufHdrUnlocked(desc);
			continue;
		}
		if (pg_atomic_compare_exchange_u64(&desc->state, &state, state + BUF_REFCOUNT_ONE))
		{
			*buf_state = state + BUF_REFCOUNT_ONE;
			return desc;
		}
	}
	return NULL;
}

/* the buffers without a page */
void
janus_empty_push(int buf_id)
{
	SpinLockAcquire(&janus->empty_lock);
	if (!JanusIsEmpty[buf_id])
	{
		const uint32 n = pg_atomic_read_u32(&janus->nempty);

		JanusEmptyIds[n] = buf_id;
		JanusIsEmpty[buf_id] = true;
		pg_atomic_write_u32(&janus->nempty, n + 1);
	}
	SpinLockRelease(&janus->empty_lock);
}

static int32
janus_empty_pop(void)
{
	int32		buf = -1;
	uint32		n;

	if (pg_atomic_read_u32(&janus->nempty) == 0)
		return -1;
	SpinLockAcquire(&janus->empty_lock);
	n = pg_atomic_read_u32(&janus->nempty);
	if (n > 0)
	{
		buf = JanusEmptyIds[n - 1];
		JanusIsEmpty[buf] = false;
		pg_atomic_write_u32(&janus->nempty, n - 1);
	}
	SpinLockRelease(&janus->empty_lock);
	return buf;
}

/* the worst page of the search leaves; its buffer is pinned */
static void
janus_worst_leaves(const BufferDesc *desc, float worth)
{
	const JanusPage p = janus_page(desc->buf_id);
	const RelFileLocator rlocator = BufTagGetRelFileLocator(&desc->tag);
	const uint32 place = p.row / 2;

	if (worth > 0)
	{
		const float level = janus_float(&janus->level);

		janus_set_float(&janus->level, level + (worth - level) / JANUS_LEVEL_KEEP);
	}
	/*
	 * A page of a scan does not leave alone, for a hole costs one more read request: the
	 * others of its run are the next victims.  The rest of its group is not judged, for
	 * that is a lookup per page, and nearly always the answer of a moment ago.
	 */
	if (p.all != JANUS_NO_PAGE && p.row % 2 != 0 && desc->tag.forkNum == MAIN_FORKNUM &&
		(janus_scanned_places() >> place & 1) != 0 && janus_scan_runs(&rlocator, place))
	{
		const BlockNumber block = desc->tag.blockNum;
		const uint64 run = pg_atomic_read_u64(janus_in_pool(rlocator.relNumber, block)) &
			JANUS_RUN_MASK << block % 64 / JANUS_RUN * JANUS_RUN;

		janus_gather_run(&rlocator, place, janus_scan_starts(place), block - block % 64,
						 run & ~(UINT64CONST(1) << block % 64));
	}
}

/* are its lines near, and is there something to write? */
static bool
janus_wants_cleaner(void)
{
	const uint64 wake = pg_atomic_read_u32(&janus->cleaner_boost) != 0 ?
		(2 * JANUS_WAKE) : JANUS_WAKE;

	return pg_atomic_read_u32(&janus->pending_dirty) != 0 ||
		(pg_atomic_read_u32(&janus->quiet) < JANUS_QUIET &&
		 pg_atomic_read_u32(&janus->nempty) == 0 &&
		 pg_atomic_read_u64(&janus->cleaned) < pg_atomic_read_u64(&janus->hand) + wake);
}

/*
 * Nothing to do if it does not sleep: it looks before it does.  If it misses something
 * at that moment, the next victim wakes it up.
 */
static void
janus_wake_cleaner(void)
{
	uint32		cleaner;

	if (pg_atomic_read_u32(&janus->cleaner) == (uint32) INVALID_PROC_NUMBER ||
		!janus_wants_cleaner())
		return;
	cleaner = pg_atomic_exchange_u32(&janus->cleaner, (uint32) INVALID_PROC_NUMBER);
	/* as in StrategyGetBuffer(), at worst this is the latch of some other process */
	if (cleaner != (uint32) INVALID_PROC_NUMBER)
		SetLatch(&GetPGProcByNumber((ProcNumber) cleaner)->procLatch);
}

BufferDesc *
janus_get_victim(uint64 *buf_state)
{
	BufferDesc *desc = NULL;
	int32		buf;

	/* it may have a page again */
	while (desc == NULL && (buf = janus_empty_pop()) >= 0)
		if (!janus_competes(buf))
			desc = janus_pin(buf, buf_state);

	/* another process may take or use the page that was chosen: then again, not for ever */
	for (int tries = 0; desc == NULL && tries < JANUS_TRIES; tries++)
	{
		JanusWorst	worst = {false};

		buf = janus_from_group(&worst);
		if (buf >= 0)
		{
			desc = janus_pin(buf, buf_state);
			continue;
		}
		(void) janus_limit(&worst);
		if (worst.buf < 0)
			break;
		desc = janus_pin(worst.buf, buf_state);
		if (desc != NULL)
			janus_worst_leaves(desc, worst.worth);
	}
	/* a page that only passes by a ring does not come in, but it takes a buffer now */
	if (process.in_ring)
		janus_tick();
	janus_wake_cleaner();
	return desc;
}

/* the background writer: it is going to sleep, and may be waked up, or it is awake */
void
janus_cleaner_sleeps(bool sleeps)
{
	pg_atomic_write_u32(&janus->cleaner, (uint32) (sleeps ? MyProcNumber : INVALID_PROC_NUMBER));
}

/* exported for CleanUntilDelay() re-check after advertising sleep */
bool
janus_cleaner_needed(void)
{
	return janus_wants_cleaner();
}

/*
 * First half of a bgwriter batch: scan ahead of the victims, populate candidate hints,
 * and return dirty buffers to write.  janus->cleaned is NOT advanced until
 * janus_cleaner_done() runs after SyncOneBuffer finishes, so foreground backends never
 * see a hint whose dirty page is still unwritten.
 */
int
janus_next_dirty_start(int *ids, uint64 *cleaned_to)
{
	const bool	boost = pg_atomic_read_u32(&janus->cleaner_boost) != 0;
	const uint64 ahead = boost ? (2 * JANUS_CLEAN) : JANUS_CLEAN;
	const uint64 hand = pg_atomic_read_u64(&janus->hand),
				end = hand + Min(ahead, janus_lines());
	uint64		line = Max(pg_atomic_read_u64(&janus->cleaned), hand);
	uint32		pending;
	int			n = 0;

	*cleaned_to = 0;
	if (!janus_wants_cleaner())
		return 0;
	pending = pg_atomic_exchange_u32(&janus->pending_dirty, 0);
	if (pending != 0)
	{
		const int32 buf = (int32) (pending - 1);
		const uint64 state = pg_atomic_read_u64(&GetBufferDescriptor(buf)->state);

		if (BUF_STATE_GET_REFCOUNT(state) == 0 && (state & BM_DIRTY) != 0)
			ids[n++] = buf;
	}
	while (line < end && n < JANUS_CLEAN)
	{
		JanusSearchMeta meta;
		const JanusWorst worst = janus_search(&line, &meta);

		if (meta.lines >= 1 && meta.lines <= JANUS_MAX_LINES)
		{
			const uint64 slot = meta.start & (JANUS_HINT_SLOTS - 1);
			uint64		hint = 0;

			if (worst.buf >= 0)
			{
				const JanusPage p = janus_page(worst.buf);

				hint = janus_pack_hint(meta.start, meta.lines, meta.k, meta.j, p.all);
			}
			pg_atomic_write_u64(&janus->hints[slot], hint);
		}
		if (worst.buf >= 0 && worst.is_dirty)
			ids[n++] = worst.buf;
	}
	*cleaned_to = line;
	return n;
}

/*
 * Second half of a bgwriter batch: called after SyncOneBuffer completes for all ids
 * returned by janus_next_dirty_start().  Publishes the new cleaned cursor and hints.
 */
void
janus_cleaner_done(uint64 cleaned_to, int n_dirty)
{
	uint64		cur = pg_atomic_read_u64(&janus->cleaned);

	pg_write_barrier();
	while (cleaned_to > cur &&
		   !pg_atomic_compare_exchange_u64(&janus->cleaned, &cur, cleaned_to))
		;
	pg_atomic_write_u32(&janus->cleaner_boost, 0);
	/* if all is clean, it is not worth to wake it up until a dirty victim is seen */
	if (n_dirty == 0)
		pg_atomic_fetch_add_u32(&janus->quiet, 1);
	else
		pg_atomic_write_u32(&janus->quiet, 0);
}

/* convenience wrapper for single-step callers (janus_server_sim) */
int
janus_next_dirty(int *ids)
{
	uint64		cleaned_to = 0;
	const int	n = janus_next_dirty_start(ids, &cleaned_to);

	if (cleaned_to > 0 || n > 0)
		janus_cleaner_done(cleaned_to, n);
	return n;
}

/*-------------------------------------------------------------------------
 * Loads and hits
 *-------------------------------------------------------------------------
 */

/* does a table scan read it?  The one of a bitmap has no ring */
static inline bool
janus_by_scan(const BufferTag *tag, int io_context)
{
	const uint32 place = janus_table_place(tag->relNumber);
	RelFileLocator rlocator;

	if (io_context == IOCONTEXT_BULKREAD)
		return true;
	if (tag->forkNum != MAIN_FORKNUM || likely((janus_scanned_places() >> place & 1) == 0))
		return false;
	rlocator = BufTagGetRelFileLocator(tag);
	return janus_scan_is_bitmap(&rlocator, place);
}

/* what is remembered of the page, and where it goes, before the victim */
bool
janus_before_load(const BufferTag *tag, int io_context)
{
	const uint64 hash = janus_hash_page(tag);
	JanusPage	past;
	bool		scan;

	process.in_ring = io_context == IOCONTEXT_VACUUM || io_context == IOCONTEXT_BULKWRITE;
	if (process.in_ring)
		return true;
	scan = janus_by_scan(tag, io_context);
	process.coming = janus_first_use(tag, scan);
	if (janus_came_back(hash, &past))
	{
		janus_learn(past, true, janus_speaks_for(past));
		process.coming = janus_used(past, scan);
	}
	if (io_context == IOCONTEXT_BULKREAD && pg_atomic_read_u32(&janus->nempty) == 0)
	{
		const uint32 span = 1U << JANUS_GROUP_SHIFT;
		const uint32 place = janus_table_place(tag->relNumber);
		const uint32 generation = janus_scan_starts(place);
		const RelFileLocator rlocator = BufTagGetRelFileLocator(tag);
		const bool	whole = (tag->blockNum % span) == 0;
		bool		stay;

		if (!whole && process.adm.valid &&
			process.adm.starts == generation &&
			process.adm.fork == tag->forkNum &&
			process.adm.last_block + 1 == tag->blockNum &&
			RelFileLocatorEquals(process.adm.rlocator, rlocator))
		{
			stay = process.adm.stay;
		}
		else
		{
			const bool	covered = (uint64) span * JANUS_LINE * JANUS_SAMPLE_TICKS >= (uint64) NBuffers;
			const JanusPage p = (covered && whole) ? process.coming : janus_first_use(tag, true);
			const float to_scans = janus_worth_to_scans(tag, place, MyProcNumber),
						worth = janus_worth_so_far(p, 0, janus_sequential_places());

			stay = Max(worth, to_scans) <= janus_float(&janus->level);
			process.adm.valid = true;
			process.adm.rlocator = rlocator;
			process.adm.fork = tag->forkNum;
			process.adm.starts = generation;
			process.adm.stay = stay;
		}
		process.adm.last_block = tag->blockNum;
		if (stay)
		{
			/* not worth a buffer: it stays in the ring, and some are remembered */
			process.in_ring = true;
			if ((hash >> 40) % JANUS_SAMPLE == 0)
				janus_remember(hash, process.coming);
		}
	}
	return process.in_ring;
}

void
janus_before_extend(const BufferTag *tag, int io_context)
{
	process.in_ring = io_context == IOCONTEXT_BULKWRITE;
	process.coming = janus_first_use(tag, false);
}

void
janus_on_new_page(BufferDesc *buf)
{
	const BufferTag *tag = &buf->tag;

	if (tag->forkNum == MAIN_FORKNUM)
	{
		const RelFileLocator rlocator = BufTagGetRelFileLocator(tag);

		pg_atomic_fetch_or_u64(janus_in_pool(tag->relNumber, tag->blockNum),
							   UINT64CONST(1) << (tag->blockNum % 64));
		janus_present_set(janus_table_place(tag->relNumber), &rlocator, tag->blockNum);
	}
	if (!process.in_ring)
	{
		uint32		none = JANUS_NO_PAGE;

		janus_tick();
		process.coming.last = (uint16) pg_atomic_read_u32(&janus->period);
		/* another process may have used the page before this one got here */
		(void) pg_atomic_compare_exchange_u32(&JanusPages[buf->buf_id], &none, process.coming.all);
	}
}

uint32
janus_on_remove(BufferDesc *buf)
{
	const BufferTag *tag = &buf->tag;

	if (tag->forkNum == MAIN_FORKNUM)
		pg_atomic_fetch_and_u64(janus_in_pool(tag->relNumber, tag->blockNum),
								~(UINT64CONST(1) << (tag->blockNum % 64)));
	return pg_atomic_exchange_u32(&JanusPages[buf->buf_id], JANUS_NO_PAGE);
}

void
janus_on_evicted(const BufferTag *tag, uint32 page)
{
	if (page != JANUS_NO_PAGE)
		janus_remember(janus_hash_page(tag), (JanusPage) {.all = page});
}

void
janus_on_hit(BufferDesc *buf, int io_context)
{
	const BufferTag *tag = &buf->tag;
	const JanusPage p = janus_page(buf->buf_id);
	uint32		old = p.all;

	/* again in the same period: nothing changes, and this is most of the hits */
	if (p.all != JANUS_NO_PAGE && p.last == (uint16) pg_atomic_read_u32(&janus->period))
		return;
	/* a VACUUM or a bulk load says nothing of who will use the page */
	if (io_context == IOCONTEXT_VACUUM || io_context == IOCONTEXT_BULKWRITE)
		return;
	if (p.all == JANUS_NO_PAGE)
	{
		/* it only passed by a ring, and somebody else uses it */
		const JanusPage first = janus_first_use(tag, janus_by_scan(tag, io_context));

		(void) pg_atomic_compare_exchange_u32(&JanusPages[buf->buf_id], &old, first.all);
	}
	/* a table scan with a ring says nothing of a page that others use */
	else if (io_context != IOCONTEXT_BULKREAD || p.row % 2 != 0)
	{
		const JanusPage next = janus_used(p, janus_by_scan(tag, io_context));

		/* of the uses at the same time, only one counts */
		if (pg_atomic_compare_exchange_u32(&JanusPages[buf->buf_id], &old, next.all))
			janus_learn(p, true, 1);
	}
}
