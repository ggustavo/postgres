/*-------------------------------------------------------------------------
 *
 * janus.c
 *	  JANUS, the buffer replacement policy (Janus0.26).
 *
 * All the pages compete by one measure, what a buffer gets from its page: the
 * most uses per unit of its time, as a power of 2 in 1/256.  For each table JANUS
 * learns at which ages its pages are used again, with one curve for each of 4
 * classes of use, and how much each value of 7 signals of a page changes it.  A
 * page that running table scans still have to read (janus_scan.c) is worth at
 * least one use in the time until the first of them comes.
 *
 * The time goes by the pages that enter: JANUS_TURN units while the pool is
 * replaced once.  Nothing of a page is updated when it is used again within
 * JANUS_BURST units of it, which is most of the hits.
 *
 * Who loads a page almost never writes one: of the pages that the searches kept, a
 * clean one leaves first.  When many of them are dirty, the background writer is
 * waked up, and writes the first ones that would leave.
 *
 * The rules are those of the simulator of the project, which has the reasons for
 * each one.  Here is what it does not have: several processes.
 *
 * Shared state and its locks
 *
 *	- JanusWords, all that is known of the page of a buffer, is one atomic of 64
 *	  bits.  Who uses the page replaces it with a compare-and-swap, and gives up if
 *	  somebody else did it first: that use counted.
 *	- The clock, the map of the blocks in the pool and the ring of the last pages
 *	  that entered are atomics too.  An error of a few units does no harm; a time
 *	  after "now" counts as now (janus_since).
 *	- The pages that the last searches kept are lists of 16, each one with a flag as
 *	  its lock.  A search takes a whole list, compares with no lock held, and gives
 *	  back what is left; another one that comes meanwhile finds it empty, and has the
 *	  pages that it looks at itself.  A process that finds the flag of its list set
 *	  does not wait, but goes to another list, and stays there: a process alone has
 *	  always the first one.  The hand is an atomic, and each search claims the
 *	  buffers that it is going to look at.  Two of them may still see one page:
 *	  only one can pin it, or finds it as it was.
 *	- One LWLock per table: what it learned.  Who teaches does not wait for it, and
 *	  loses that lesson if it is busy, so a hit never waits here.  A search takes it
 *	  shared, to draw notes from the curves, and does not wait either.  Only what a
 *	  scan reads may wait for it, to know if it is worth to enter (janus_learned).
 *	- A spinlock per set of the pages that left, for some loads and stores.
 *	- The background writer says in an atomic that it sleeps.  Who wakes it up takes
 *	  that back, so it is waked up once.  It reads the lists without their flags.
 *
 * No lock is taken with another one of these held, nor with a buffer header locked.
 *
 * Every operation takes a bounded number of steps, whatever the size of the pool,
 * except the last resort of freelist.c, a clock sweep, when all the pages that some
 * searches compared are in use.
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
#include "common/pg_prng.h"
#include "miscadmin.h"
#include "pgstat.h"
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

#define JANUS_TURN				1024
#define JANUS_TIME_MASK			0xFFFF
#define JANUS_OLDEST			(32 * JANUS_TURN)	/* a page does not get older than this */
#define JANUS_BURST				4		/* units: uses closer than this are one, */
#define JANUS_BURST_LOADS		16		/* or as many loads, in a small pool */

/* how fast the time goes against that of the clock, to know when a scan will come */
#define JANUS_RATE_UNITS		32		/* measured each time that it moves so much, */
#define JANUS_RATE_KEEP			0.75f	/* and this is kept of the last value */
#define JANUS_NO_SCAN			INT16_MIN	/* the worth of a page that no scan will read */
#define JANUS_ASK_SHIFT			4		/* the scans are asked once for 16 blocks that one reads */
#define JANUS_NOT_ASKED			INT32_MIN

/* the uses of a page, in halves, lose half of their value in 4 turns, or in 16 */
#define JANUS_USES_SHIFT		12
#define JANUS_LONG_USES_SHIFT	14
#define JANUS_MANY_USES			41		/* 6 uses of the longer count, a power of 2 in 1/16 */

/*
 * What is learned of the pages.  The first age is 1/64 of a turn, then there are 4
 * for each power of 2.  A signal changes all the ages of a band alike.
 */
#define JANUS_AGES				40
#define JANUS_FIRST_AGE			(JANUS_TURN / 64)
#define JANUS_BANDS				8		/* two vectors of 4 */
#define JANUS_LEARN_NEWS		512		/* a table learns with so many uses, */
#define JANUS_NEWS_DIV			32		/* or 1/32 of a smaller pool, */
#define JANUS_WAITS_NEWS		16		/* or with so many times more waits, */
#define JANUS_LEARN_UNITS		(JANUS_TURN / 8)	/* but not sooner than this */
#define JANUS_LEARN_KEEP		0.98f	/* the past, each time */
#define JANUS_PRIOR_PAGES		8		/* with no data: as many pages, that come back */
#define JANUS_PRIOR_SHARE		0.2f	/* in the same share at each age, as in an LRU, */
#define JANUS_PRIOR_SCAN		64		/* or once in so many turns after a table scan */
#define JANUS_STEP				3		/* of an effect, for a use not foreseen, over */
#define JANUS_STEP_USES			32		/* the uses foreseen so far with that signal, */
#define JANUS_STEP_USES_MAX		5000	/* so that it still follows a change */
#define JANUS_EFFECT_MAX		9		/* powers of 2 */
#define JANUS_LOG2_E			1.442695f
#define JANUS_CAUTION			0.85f	/* share of an effect that a decision counts on */
#define JANUS_GROWTH			5		/* the notes are drawn again with 1/5 more news */
#define JANUS_SKIP				4		/* a use in the first band teaches 1 time in 8 */

/*
 * The signals of a page, each a row of the effects of its table: how much it was
 * used until now (16 values), the kind of the transaction (its first two tables,
 * 16), how many of the 64 blocks around it are in the pool (16), the place of the
 * access in the transaction (16), how much the page used just before is used (8), how
 * far the block is from the end (4) and how many blocks beside it are there (4).
 */
#define JANUS_SIGNALS			7
#define JANUS_ROWS				(4 * 16 + 8 + 2 * 4)
#define JANUS_MAP_DIV			4		/* words of the map of the pool: 1/4 of its pages */

/* the search of a victim */
#define JANUS_HAND				24		/* pages looked at, */
#define JANUS_HAND_MAX			256		/* in so many buffers at most */
#define JANUS_KEPT				16		/* the worst pages seen, for the next victims */
#define JANUS_WAKE				8		/* dirty ones among them that wake the background writer */
#define JANUS_KEPT_LISTS		16		/* so many of these; a power of 2 */
#ifndef JANUS_TRIES				/* the simulator has a single one */
#define JANUS_TRIES				16		/* searches for a page not in use, before the clock sweep */
#endif
#define JANUS_WAIT				128		/* half a power of 2: what a band of waiting costs */
#define JANUS_QUEUES			5
#define JANUS_MARGIN			512		/* a page worth so much more than the victims waits */
#define JANUS_WAIT_MAX			JANUS_TURN	/* for this long at most */
#define JANUS_LEVEL_SHIFT		6		/* the level follows the last 64 victims */
#define JANUS_DIRTY				64		/* a write is saved too: 1/4 of a power of 2 */

/* a page that a table scan reads, and no other scan will */
#define JANUS_DOOR_LOADS		4		/* one search for so many of these, */
#define JANUS_DOOR_HAND			32		/* that looks at so many pages */
#define JANUS_FLOOR				(-17 * 256)	/* it does not enter for one use in 128 turns */

/* the pages that left: sets of 4, one entry per buffer */
#define JANUS_WAYS				4
#define JANUS_SCAN_SAMPLE		16		/* and one of so many that only passed by a ring */

/* 4 or 8 numbers at a time, which GCC and Clang turn into SSE2 or NEON */
typedef float Floats __attribute__((vector_size(16)));
typedef int32 Ints __attribute__((vector_size(16)));
typedef int16 Shorts __attribute__((vector_size(16)));


/* a number for each band */
typedef struct Bands
{
	Floats		v[JANUS_BANDS / 4];
} Bands;

/*
 * The pages of a table that learn apart: used once, or a few or many times, or only
 * by table scans.  When another scan is still coming to one of these, there is
 * nothing to learn from it: when it is used again is known.  0 is of a buffer whose
 * page does not compete with the others.
 */
enum
{
	JANUS_NONE, JANUS_ONCE, JANUS_FEW, JANUS_MANY, JANUS_SCANNED, JANUS_WANTED,
	JANUS_CLASSES = JANUS_SCANNED
};

/* all that is known of a page, written at once when it is used */
typedef union JanusWord
{
	uint64		all;			/* 0: none */
	struct
	{
		uint64		time:16,	/* of the last use that counted */
					class:3,
					table:6,	/* its place */
					uses:8,
					long_uses:8,
		/* the signals */
					used:4,
					kind:4,
					around:4,
					place:4,
					before:3,
					end:2,
					beside:2;
	};
} JanusWord;

StaticAssertDecl(sizeof(JanusWord) == sizeof(uint64), "a JanusWord is one atomic");

/*
 * What the page of a buffer was worth when a search looked at it, and when it has to
 * look again, because the page may be worth little by then.  Written by the searches;
 * who uses or removes the page may set due, and who visits it seen.
 */
typedef union JanusLook
{
	uint64		all;
	struct
	{
		uint16		seen,		/* the time in the word then, */
					version;	/* and that of what its table knew */
		int16		worth;
		uint16		due;		/* when to look at it again */
	};
} JanusLook;

/* what the page of a buffer is worth at the start of each band of ages */
typedef union JanusNote
{
	Shorts		v;
	int16		worth[JANUS_BANDS];
} JanusNote;

/* what a value of a signal changes */
typedef struct JanusRow
{
	Bands		effect,			/* powers of 2 that multiply the uses of a band */
				foreseen;		/* uses, for the size of the step */
} JanusRow;

/* the pages of a table with the same class of uses */
typedef struct JanusTable
{
	JanusRow	row[JANUS_ROWS];
	Shorts		effect[JANUS_ROWS];	/* what a decision counts on, as it was when the table learned */
	Bands		rate,			/* logarithm of the share of pages not used in a band, */
				spent;			/* and of the share of its time that a page stays */
	Shorts		start;			/* to add to the worth computed by bands, 1/256 */
	int16		shape[JANUS_AGES];	/* worth at an age, less that at the start of its band */
	float		back[JANUS_AGES],	/* pages used again at this age */
				lost[JANUS_AGES],	/* pages not used until this age, where they were seen last */
				again[JANUS_AGES],	/* of those, the ones seen before, from this age on */
				begun[JANUS_AGES],	/* share of the uses of its band foreseen before an age, */
				by_unit[JANUS_AGES];	/* and in each unit of it */
} JanusTable;

/* the pages that left */
typedef struct JanusGone
{
	JanusWord	word[JANUS_WAYS];
	uint16		tag[JANUS_WAYS],	/* 0: no page */
				left[JANUS_WAYS];	/* when */
	slock_t		lock;
} JanusGone;

typedef struct JanusKept
{
	int32		buf;
	int			worth;
	uint64		word;
} JanusKept;

typedef struct JanusKeptList
{
	int			n;
	JanusKept	page[JANUS_KEPT];
} JanusKeptList;

typedef struct JanusKeptShared
{
	pg_atomic_flag busy;		/* for one copy of the list */
	JanusKeptList list;
	char		pad[PG_CACHE_LINE_SIZE];
} JanusKeptShared;

/* the state of what is learned of a table */
typedef struct JanusPlace
{
	LWLock		lock;			/* of JanusLearned for this table, and the two counts below */
	uint64		all_news,
				grown_news;		/* the news for the next version */
	pg_atomic_uint32 news;		/* lessons since the table learned, a wait counts 1 */
	char		pad[PG_CACHE_LINE_SIZE];

	/* read much more than written */
	pg_atomic_uint32 learned_at;
	pg_atomic_uint32 version;	/* of the notes */
	pg_atomic_uint32 last_block;	/* of the table, among those seen */
} JanusPlace;

typedef union JanusPlacePadded
{
	JanusPlace	p;
	char		pad[TYPEALIGN(PG_CACHE_LINE_SIZE, sizeof(JanusPlace))];
} JanusPlacePadded;

typedef struct JanusShared
{
	/* written for each load */
	pg_atomic_uint64 clock;		/* pages that entered, and buffers given to rings */
	pg_atomic_uint64 loads;		/* only the first ones */
	char		pad1[PG_CACHE_LINE_SIZE - 2 * sizeof(pg_atomic_uint64)];

	/* read for each hit, written once in 1/1024 of the pool */
	pg_atomic_uint32 now;		/* the time, in units */
	pg_atomic_uint32 rate;		/* units of time in a nanosecond, a float, */
	pg_atomic_uint32 rate_now;	/* and both times when it was measured */
	pg_atomic_uint64 rate_ns;
	char		pad2[PG_CACHE_LINE_SIZE - 3 * sizeof(pg_atomic_uint32) - sizeof(pg_atomic_uint64) - 4];

	/* what the searches keep */
	pg_atomic_uint64 hand;		/* buffers looked at; it goes round the pool */
	pg_atomic_uint32 door_loads;	/* since the last search for a page of a scan */
	pg_atomic_uint32 level;		/* what the victims are worth, 1/4096, an int */
	pg_atomic_uint32 cleaner;	/* the background writer, if it sleeps */
	char		pad3[PG_CACHE_LINE_SIZE - 3 * sizeof(pg_atomic_uint64)];
	JanusKeptShared kept[JANUS_KEPT_LISTS];

	/* the buffers without a page, a stack */
	slock_t		empty_lock;
	pg_atomic_uint32 nempty;
	char		pad5[PG_CACHE_LINE_SIZE];

	JanusPlacePadded place[JANUS_TABLES];
} JanusShared;

static JanusShared *janus = NULL;
pg_atomic_uint64 *JanusWords = NULL;
static pg_atomic_uint64 *JanusLooks = NULL;
/*
 * Two searches that look at one buffer at the same time may, in a short window, leave
 * the note of what it had before; an estimate, that lasts until the page is used or the
 * table learns.
 */
static JanusNote *JanusNotes = NULL;
static JanusGone *JanusGones = NULL;
static pg_atomic_uint64 *JanusEntered = NULL;	/* the last pages that entered, a
												 * ring: buffer << 16 | time */
static pg_atomic_uint64 *JanusMap = NULL;	/* a bit per block, set if it is in the pool;
											 * no tag, so with mistakes */
static int32 *JanusEmptyIds = NULL;
static bool *JanusIsEmpty = NULL;	/* it is in the stack */
static JanusTable (*JanusLearned)[JANUS_CLASSES] = NULL;

/* never change after the start of the server, so each process has them */
static struct
{
	uint32		ngone,
				map_words,
				enough_news,
				burst;
	uint32		queue[JANUS_QUEUES];	/* loads ago of the new pages compared */
	uint32		age_start[JANUS_AGES + 1];
	float		age_units[JANUS_AGES],	/* that an age lasts */
				band_time[JANUS_BANDS];
	Bands		band_units,
				passed[JANUS_BANDS],	/* 1 in the bands before this one, */
				here[JANUS_BANDS];	/* and in this one, over -log2(e) */
	uint32		band_start[JANUS_BANDS];
	int16		wait[JANUS_AGES],	/* cost of waiting for the next band */
				log2_uses[256];
	uint8		band[JANUS_AGES],
				skip[JANUS_BANDS],
				beside[32],
				around[65];		/* two values for each power of 2 of the blocks in the pool */
}			fixed;

static const uint8 janus_first_age[JANUS_BANDS + 1] = {0, 8, 13, 18, 23, 28, 32, 36, JANUS_AGES};

/* what a process knows of its own transaction, and of the page that it is loading */
static struct
{
	LocalTransactionId lxid;
	JanusWord	before;			/* of the page used just before, */
	uint32		before_at,		/* and when */
				place,			/* accesses in the transaction */
				rel[2],			/* its first two tables, */
				kind;			/* a hash of them */
	/* the blocks that its table scan reads now */
	RelFileLocator scan_rel;
	uint32		scan_blocks;
	int			promised,		/* what they are worth to the other scans, */
				learned;		/* and by the table, with nothing remembered of the page */
	/* the page being loaded */
	bool		in_ring;		/* it only passes by a ring */
	uint32		scanned;		/* JANUS_NONE if no table scan reads it, or the class that it gives */
	JanusWord	past;			/* what is remembered of the page, class 0: nothing */
	bool		searched;		/* its victim was searched, */
	int32		left;			/* and it is this buffer that a ring left, or -1 */
	/* what a few uses out of many teach */
	uint32		chance;
}			process;

static void janus_learn_table(uint32 slot, uint32 now);

/*-------------------------------------------------------------------------
 * Shared memory
 *-------------------------------------------------------------------------
 */
static void JanusShmemRequest(void *arg);
static void JanusShmemInit(void *arg);
static void JanusShmemAttach(void *arg);

const ShmemCallbacks JanusShmemCallbacks = {
	.request_fn = JanusShmemRequest,
	.init_fn = JanusShmemInit,
	.attach_fn = JanusShmemAttach,
};

static void
janus_set_fixed(void)
{
	static const int parts[JANUS_QUEUES] = {256, 64, 16, 4, 1};
	uint32		start = 0;

	memset(&fixed, 0, sizeof(fixed));
	fixed.ngone = Max(NBuffers / JANUS_WAYS, 1);
	fixed.map_words = Max(NBuffers / JANUS_MAP_DIV, 1);
	for (int i = 0; i < JANUS_QUEUES; i++)
		fixed.queue[i] = NBuffers / parts[i];
	fixed.burst = Max(JANUS_BURST_LOADS * JANUS_TURN / NBuffers, JANUS_BURST);
	fixed.enough_news = JANUS_WAITS_NEWS * Min(NBuffers / JANUS_NEWS_DIV, JANUS_LEARN_NEWS);

	for (int band = 0; band < JANUS_BANDS; band++)
	{
		const int	first = janus_first_age[band];
		const int	end = janus_first_age[band + 1];
		const int	octave = end / 4 - 1;

		for (int i = first; i < end; i++)
		{
			const uint32 length = JANUS_FIRST_AGE * (i == 0 ? 4 : 1 << (i - 1) / 4) / 4;

			fixed.band[i] = band;
			fixed.age_start[i] = start;
			fixed.age_units[i] = length;
			fixed.band_time[band] += length;
			fixed.wait[i] = band + 1 == JANUS_BANDS ? PG_INT16_MAX : JANUS_WAIT * Min(end - i, 4) / 4;
			start += length;
		}
		for (int b = 0; b < JANUS_BANDS; b++)
		{
			fixed.passed[band].v[b / 4][b % 4] = (b < band ? 1 : 0) / -JANUS_LOG2_E;
			fixed.here[band].v[b / 4][b % 4] = (b == band ? 1 : 0) / -JANUS_LOG2_E;
		}
		fixed.band_units.v[band / 4][band % 4] = fixed.band_time[band];
		fixed.band_start[band] = fixed.age_start[first];
		/* the bands of up to 1/32 of a turn, 1/16, ... */
		fixed.skip[band] = octave < JANUS_SKIP ? JANUS_SKIP - octave : 0;
	}
	fixed.age_start[JANUS_AGES] = PG_UINT32_MAX;
	for (int i = 0; i < 256; i++)
		fixed.log2_uses[i] = i ? floorf(16 * log2f((float) i / 2)) : -1000;
	for (int i = 0; i < 32; i++)
	{
		const int	blocks = (i & 1) + (i >> 1 & 1) + (i >> 3 & 1) + (i >> 4 & 1);

		fixed.beside[i] = Min(blocks, 3);
	}
	for (int i = 1; i <= 64; i++)
		fixed.around[i] = 2 * log2(i) + 1.001;
}

static void
JanusShmemRequest(void *arg)
{
	/* NBuffers is not known when the fixed numbers are of an older server */
	janus_set_fixed();

	ShmemRequestStruct(.name = "JANUS State",
					   .size = sizeof(JanusShared),
					   .ptr = (void **) &janus);
	ShmemRequestStruct(.name = "JANUS Page Words",
					   .size = NBuffers * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusWords);
	ShmemRequestStruct(.name = "JANUS Page Looks",
					   .size = NBuffers * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusLooks);
	ShmemRequestStruct(.name = "JANUS Page Notes",
					   .size = NBuffers * sizeof(JanusNote),
					   .ptr = (void **) &JanusNotes);
	ShmemRequestStruct(.name = "JANUS Pages Gone",
					   .size = fixed.ngone * sizeof(JanusGone),
					   .ptr = (void **) &JanusGones);
	ShmemRequestStruct(.name = "JANUS Pages Entered",
					   .size = NBuffers * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusEntered);
	ShmemRequestStruct(.name = "JANUS Block Map",
					   .size = fixed.map_words * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &JanusMap);
	ShmemRequestStruct(.name = "JANUS Empty Buffers",
					   .size = NBuffers * sizeof(int32),
					   .ptr = (void **) &JanusEmptyIds);
	ShmemRequestStruct(.name = "JANUS Empty Marks",
					   .size = NBuffers * sizeof(bool),
					   .ptr = (void **) &JanusIsEmpty);
	ShmemRequestStruct(.name = "JANUS Curves",
					   .size = JANUS_TABLES * sizeof(*JanusLearned),
					   .ptr = (void **) &JanusLearned);
}

static void
JanusShmemInit(void *arg)
{
	int			tranche;

	memset(janus, 0, sizeof(*janus));
	pg_atomic_init_u64(&janus->clock, 0);
	pg_atomic_init_u64(&janus->loads, 0);
	pg_atomic_init_u32(&janus->now, 0);
	pg_atomic_init_u32(&janus->rate, 0);
	pg_atomic_init_u32(&janus->rate_now, 0);
	pg_atomic_init_u64(&janus->rate_ns, 0);
	pg_atomic_init_u64(&janus->hand, 0);
	pg_atomic_init_u32(&janus->door_loads, 0);
	pg_atomic_init_u32(&janus->level, 0);
	pg_atomic_init_u32(&janus->cleaner, (uint32) INVALID_PROC_NUMBER);
	for (int i = 0; i < JANUS_KEPT_LISTS; i++)
		pg_atomic_init_flag(&janus->kept[i].busy);

	for (int i = 0; i < NBuffers; i++)
	{
		pg_atomic_init_u64(&JanusWords[i], 0);
		pg_atomic_init_u64(&JanusLooks[i], 0);
		pg_atomic_init_u64(&JanusEntered[i], 0);
	}
	memset(JanusNotes, 0, NBuffers * sizeof(JanusNote));
	memset(JanusGones, 0, fixed.ngone * sizeof(JanusGone));
	for (uint32 i = 0; i < fixed.ngone; i++)
		SpinLockInit(&JanusGones[i].lock);
	for (uint32 i = 0; i < fixed.map_words; i++)
		pg_atomic_init_u64(&JanusMap[i], 0);

	/* all the buffers start empty, and buffer 0 is the first one used */
	SpinLockInit(&janus->empty_lock);
	pg_atomic_init_u32(&janus->nempty, 0);
	memset(JanusIsEmpty, 0, NBuffers * sizeof(bool));
	for (int i = NBuffers - 1; i >= 0; i--)
		janus_empty_push(i);

	memset(JanusLearned, 0, JANUS_TABLES * sizeof(*JanusLearned));
	tranche = LWLockNewTrancheId("JanusTable");
	for (int slot = 0; slot < JANUS_TABLES; slot++)
	{
		JanusPlace *p = &janus->place[slot].p;

		LWLockInitialize(&p->lock, tranche);
		pg_atomic_init_u32(&p->news, 0);
		pg_atomic_init_u32(&p->learned_at, 0);
		pg_atomic_init_u32(&p->version, 0);
		pg_atomic_init_u32(&p->last_block, 0);
		janus_learn_table(slot, 0);
	}
}

static void
JanusShmemAttach(void *arg)
{
	janus_set_fixed();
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
janus_float(uint32 bits)
{
	float		f;

	memcpy(&f, &bits, sizeof(f));
	return f;
}

static inline uint32
janus_bits(float f)
{
	uint32		bits;

	memcpy(&bits, &f, sizeof(bits));
	return bits;
}

static inline uint32
janus_now(void)
{
	return pg_atomic_read_u32(&janus->now);
}

/*
 * The units from then to now.  No page is older than JANUS_OLDEST and a turn, when it
 * is visited, so what looks much older was written by a process that saw a later
 * time than this one.
 */
static inline uint32
janus_since(uint32 now, uint32 then)
{
	const uint32 units = (now - then) & JANUS_TIME_MASK;

	return units < JANUS_TIME_MASK + 1 - JANUS_OLDEST / 4 ? units : 0;
}

/* the time moves on: how much of it there is in a nanosecond */
static void
janus_measure_rate(uint32 now)
{
	uint32		then = pg_atomic_read_u32(&janus->rate_now);
	uint64		then_ns = pg_atomic_read_u64(&janus->rate_ns);
	uint64		now_ns = janus_clock_ns();
	float		rate;

	/* only one process does it */
	if ((int32) (now - then) < JANUS_RATE_UNITS || now_ns <= then_ns ||
		!pg_atomic_compare_exchange_u32(&janus->rate_now, &then, now))
		return;
	if (then_ns != 0)
	{
		const float before = janus_float(pg_atomic_read_u32(&janus->rate));

		rate = (float) (now - then) / (float) (now_ns - then_ns);
		if (before != 0)
			rate = JANUS_RATE_KEEP * before + (1 - JANUS_RATE_KEEP) * rate;
		pg_atomic_write_u32(&janus->rate, janus_bits(rate));
	}
	pg_atomic_write_u64(&janus->rate_ns, now_ns);
}

/*-------------------------------------------------------------------------
 * What is known of a page when it is used
 *-------------------------------------------------------------------------
 */
uint32
janus_table_place(RelFileNumber relnumber)
{
	return murmurhash32(relnumber) % JANUS_TABLES;
}

/* the hash of a page, for what is remembered of it; the bits are independent */
static inline uint64
janus_hash_page(const BufferTag *tag)
{
	uint64		x = ((uint64) tag->relNumber << 32 | tag->blockNum) ^
		((uint64) (tag->dbOid * 31 + tag->spcOid) << 32 | (uint32) tag->forkNum << 29) *
		UINT64CONST(0x9E3779B97F4A7C15);

	x ^= x >> 30;
	x *= UINT64CONST(0xbf58476d1ce4e5b9);
	x ^= x >> 27;
	x *= UINT64CONST(0x94d049bb133111eb);
	x ^= x >> 31;
	return x;
}

/* the word of the map for the 64 blocks around this one */
static inline pg_atomic_uint64 *
janus_map_word(const BufferTag *tag)
{
	uint64		h = ((uint64) tag->relNumber << 32 | tag->blockNum / 64) *
		UINT64CONST(0x9E3779B97F4A7C15);

	return &JanusMap[((h >> 32) * fixed.map_words) >> 32];
}

/* the page enters or leaves */
static inline void
janus_map_set(const BufferTag *tag, bool in)
{
	const uint64 bit = UINT64CONST(1) << (tag->blockNum % 64);

	if (tag->forkNum != MAIN_FORKNUM)
		return;
	if (in)
		pg_atomic_fetch_or_u64(janus_map_word(tag), bit);
	else
		pg_atomic_fetch_and_u64(janus_map_word(tag), ~bit);
}

static inline uint32
janus_count_bits(uint64 x)
{
	x -= x >> 1 & 0x5555555555555555ULL;
	x = (x & 0x3333333333333333ULL) + (x >> 2 & 0x3333333333333333ULL);
	return (uint32) (((x + (x >> 4)) & 0x0F0F0F0F0F0F0F0FULL) * 0x0101010101010101ULL >> 56);
}

/*
 * A count of uses, in halves.  All counts lose half of their value at the same
 * moments, when the time gets to a multiple of 2^shift, so a use late in the
 * period adds more.  The two functions give the count with one use more, and the
 * power of 2 of its value at this moment, in 1/16.
 */
static inline uint32
janus_periods(uint32 then, uint32 now, int shift)
{
	return (((now & JANUS_TIME_MASK) >> shift) - ((then & JANUS_TIME_MASK) >> shift)) & (JANUS_TIME_MASK >> shift);
}

static inline uint32
janus_count_use(uint32 uses, uint32 then, uint32 now, int shift)
{
	const uint32 periods = janus_periods(then, now, shift);

	/* 2 * 2^(part of the period), rounded: 2 2 2 3 3 3 4 4 */
	uses = (periods < 8 ? uses >> periods : 0) + (0x44333222 >> (now >> (shift - 3) & 7) * 4 & 7);
	return uses < 255 ? uses : 255;
}

static inline int
janus_uses_log2(uint32 uses, uint32 then, uint32 now, int shift)
{
	const uint32 periods = janus_periods(then, now, shift);

	return fixed.log2_uses[periods < 8 ? uses >> periods : 0] - (int) (now >> (shift - 4) & 15);
}

/* every access, before anything else: where the process is in its transaction */
static inline void
janus_transaction(const BufferTag *tag)
{
	const LocalTransactionId lxid = MyProc->vxid.lxid;

	if (process.lxid != lxid || process.place == 0)
	{
		/* each process draws other lessons */
		if (process.chance == 0)
			process.chance = pg_prng_uint32(&pg_global_prng_state);
		process.lxid = lxid;
		process.place = 0;
		process.rel[0] = tag->relNumber;
		process.rel[1] = 0;
		process.kind = 0;
	}
	if (process.place < PG_INT32_MAX)
		process.place++;
	if (process.rel[1] == 0)
	{
		if (tag->relNumber != process.rel[0])
			process.rel[1] = tag->relNumber;
		if (process.rel[1] != 0 || process.kind == 0)
			process.kind = (uint32) (((uint64) process.rel[0] * UINT64CONST(0x9E3779B97F4A7C15) ^
									  (uint64) (process.rel[1] * 31 + 5) * UINT64CONST(0xC2B2AE3D27D4EB4F)) >> 33) |
				1U << 31;
	}
}

/*
 * The page is used: its word, from the last one or from what was remembered.
 * scanned: the class that a table scan gives it, or JANUS_NONE.
 */
static JanusWord
janus_use(const BufferTag *tag, uint32 slot, JanusWord past, uint32 now, uint32 scanned)
{
	const uint32 octave = pg_leftmost_one_pos32(process.place) + 1;
	int			used;
	uint32		long_uses;
	uint64		word;

	/* a process that saw a later time than this one used it */
	if (past.all != 0 && janus_since(now, past.time) == 0)
		now = past.time;
	used = janus_uses_log2(past.uses, past.time, now, JANUS_USES_SHIFT);
	long_uses = janus_count_use(past.long_uses, past.time, now, JANUS_LONG_USES_SHIFT);

	word = (uint64) (now & JANUS_TIME_MASK) |
		(uint64) (scanned != JANUS_NONE ? scanned : past.class == JANUS_NONE ? JANUS_ONCE :
				  janus_uses_log2(long_uses, now, now, JANUS_LONG_USES_SHIFT) >= JANUS_MANY_USES ? JANUS_MANY : JANUS_FEW) << 16 |
		(uint64) slot << 19 |
		(uint64) janus_count_use(past.uses, past.time, now, JANUS_USES_SHIFT) << 25 |
		(uint64) long_uses << 33 |
	/* from half a use on, two values for each power of 2 */
		(uint64) (used < -16 ? 0 : used < 96 ? ((used + 16) >> 3) + 1 : 15) << 41 |
		(uint64) (process.kind & 15) << 45 |
		(uint64) Min(octave, 15) << 53;
	if (process.before.all != 0)
	{
		const int	before = janus_uses_log2(process.before.uses, process.before.time,
											 process.before_at, JANUS_USES_SHIFT);

		word |= (uint64) (before < -8 ? 0 : before < 88 ? ((before + 8) >> 4) + 1 : 7) << 57;
	}
	if (tag->forkNum == MAIN_FORKNUM)
	{
		const uint64 map = pg_atomic_read_u64(janus_map_word(tag));
		const uint32 bit = tag->blockNum % 64;
		const uint32 nbuffers = NBuffers;
		pg_atomic_uint32 *last_block = &janus->place[slot].p.last_block;
		uint32		last = pg_atomic_read_u32(last_block),
					distance;

		if (tag->blockNum > last)
		{
			last = tag->blockNum;
			pg_atomic_write_u32(last_block, last);
		}
		distance = last - tag->blockNum;
		word |= (uint64) fixed.around[janus_count_bits(map)] << 49 |
			(uint64) ((distance < nbuffers) + (distance < nbuffers / 8) + (distance < nbuffers / 64)) << 60 |
		/* those of another word count as out */
			(uint64) fixed.beside[(bit >= 2 ? map >> (bit - 2) : map << (2 - bit)) & 31] << 62;
	}
	return (JanusWord) {.all = word};
}

/*-------------------------------------------------------------------------
 * What is learned of the pages
 *-------------------------------------------------------------------------
 */
static inline JanusTable *
janus_table(JanusWord word)
{
	return &JanusLearned[word.table][(word.class < JANUS_WANTED ? word.class : JANUS_SCANNED) - 1];
}

/* 4 for each power of 2: the exponent of a float and the first 2 bits after it */
static inline int
janus_age(uint32 units)
{
	union
	{
		float		f;
		int32		bits;
	}			n = {(float) (int32) units};
	const int	age = (n.bits >> 21) - ((127 + 31 - __builtin_clz(JANUS_FIRST_AGE)) << 2) + 1;

	return age < 0 ? 0 : age < JANUS_AGES ? age : JANUS_AGES - 1;
}

static inline Floats
janus_least(Floats a, Floats b)
{
	const Ints	first = a < b;

	return (Floats) ((first & (Ints) a) | (~first & (Ints) b));
}

static inline Floats
janus_most(Floats a, Floats b)
{
	const Ints	first = a > b;

	return (Floats) ((first & (Ints) a) | (~first & (Ints) b));
}

/* 2^x for x > -126, up to 0.01% off */
static inline Floats
janus_exp2(Floats x)
{
	const Floats y = x + 127;
	const Ints	whole = __builtin_convertvector(y, Ints);
	const Floats part = y - __builtin_convertvector(whole, Floats);

	return (Floats) (whole << 23) * (1 + part * (0.6958335f + part * (0.2260672f + part * 0.0780845f)));
}

/* the inverse, up to 0.001 off */
static inline Floats
janus_log2(Floats x)
{
	const Ints	bits = (Ints) x;
	const Floats m = (Floats) ((bits & 0x007FFFFF) | 0x3F000000);

	return __builtin_convertvector(bits, Floats) * 1.1920928955078125e-7f - 124.22551499f -
		1.498030302f * m - 1.72587999f / (0.3520887068f + m);
}

/* 2^x with a line between two whole powers: what the signals change goes by it */
static inline Floats
janus_exp2_lines(Floats x)
{
	return (Floats) __builtin_convertvector((x + 127) * 8388608.0f, Ints);
}

/* the row of each signal of the page */
static inline void
janus_rows(JanusWord word, uint32 *row)
{
	const uint32 signals = (uint32) (word.all >> 41);

	row[0] = signals & 15;
	row[1] = 16 + (signals >> 4 & 15);
	row[2] = 32 + (signals >> 8 & 15);
	row[3] = 48 + (signals >> 12 & 15);
	row[4] = 64 + (signals >> 16 & 7);
	row[5] = 72 + (signals >> 19 & 3);
	row[6] = 76 + (signals >> 21 & 3);
}

/*
 * What a page is worth at the start of each band: the most uses per unit of time
 * that a buffer gets from it, if it stays until the best end: after 1, 2, 4 or 8
 * bands.  With no use, the page gives nothing and the time goes on.
 *
 * left: the share of pages not used in each band; time: how long they stay in it.
 */
static inline Bands
janus_worth_of_bands(Bands left, Bands time)
{
	const Floats one = {1, 1, 1, 1};
	Floats		l0 = left.v[0],
				l1 = left.v[1],
				t0 = time.v[0],
				t1 = time.v[1],
				best0 = (one - l0) / t0,
				best1 = (one - l1) / t1,
				next;

	next = __builtin_shufflevector(t0, t1, 1, 2, 3, 4);
	t0 += l0 * next;
	next = __builtin_shufflevector(l0, l1, 1, 2, 3, 4);
	l0 *= next;
	next = __builtin_shufflevector(t1, one, 1, 2, 3, 4);
	t1 += l1 * next;
	next = __builtin_shufflevector(l1, one, 1, 2, 3, 4);
	l1 *= next;
	best0 = janus_most(best0, (one - l0) / t0);
	best1 = janus_most(best1, (one - l1) / t1);

	next = __builtin_shufflevector(t0, t1, 2, 3, 4, 5);
	t0 += l0 * next;
	next = __builtin_shufflevector(l0, l1, 2, 3, 4, 5);
	l0 *= next;
	next = __builtin_shufflevector(t1, one, 2, 3, 4, 5);
	t1 += l1 * next;
	next = __builtin_shufflevector(l1, one, 2, 3, 4, 5);
	l1 *= next;
	best0 = janus_most(best0, (one - l0) / t0);
	best1 = janus_most(best1, (one - l1) / t1);

	t0 += l0 * t1;
	l0 *= l1;
	best0 = janus_most(best0, (one - l0) / t0);
	return (Bands) {{janus_log2(best0 + 1e-12f), janus_log2(best1 + 1e-12f)}};
}

/* powers of 2 in 1/256 */
static inline Shorts
janus_shorts(Bands x)
{
	const Shorts low = (Shorts) __builtin_convertvector(x.v[0] * 256, Ints),
				high = (Shorts) __builtin_convertvector(x.v[1] * 256, Ints);

	return __builtin_shufflevector(low, high, 0, 2, 4, 6, 8, 10, 12, 14);
}

/* the note of a page: the curve of its table, moved by its signals */
static void __attribute__((noinline))
janus_draw(const JanusTable *t, JanusWord word, JanusNote *note)
{
	const Shorts none = {0};
	uint32		row[JANUS_SIGNALS];
	Shorts		sum;
	Bands		left,
				time;

	janus_rows(word, row);
	sum = t->effect[row[0]] + t->effect[row[1]] + t->effect[row[2]] + t->effect[row[3]] +
		t->effect[row[4]] + t->effect[row[5]] + t->effect[row[6]];
	for (int half = 0; half < 2; half++)
	{
		/* as in janus_exp2_lines, from the powers in 1/256 */
		const Ints	power = (Ints) (half == 0 ?
									__builtin_shufflevector(none, sum, 0, 8, 1, 9, 2, 10, 3, 11) :
									__builtin_shufflevector(none, sum, 4, 12, 5, 13, 6, 14, 7, 15)) >> 1;
		const Floats change = (Floats) (power + (127 << 23)),
					most = {-86, -86, -86, -86};

		left.v[half] = janus_exp2(janus_most(t->rate.v[half] * change, most));
		time.v[half] = fixed.band_units.v[half] * janus_exp2(janus_most(t->spent.v[half] * change, most));
	}
	note->v = janus_shorts(janus_worth_of_bands(left, time)) + t->start;
}

/* a bit for each true one */
static inline uint32
janus_mask(Shorts x)
{
	typedef uint64 Halves __attribute__((vector_size(16)));
	const Halves h = (Halves) x;

	return (uint32) ((h[0] & 0x0008000400020001ULL) * 0x0001000100010001ULL >> 48 |
					 (h[1] & 0x0080004000200010ULL) * 0x0001000100010001ULL >> 48);
}

/* what the note says of an age: never less than what it is worth a little later */
static inline int
janus_worth_at(const JanusTable *t, const JanusNote *note, int age)
{
	const int	band = fixed.band[age],
				here = note->worth[band] + t->shape[age],
				later = note->worth[band + (band + 1 < JANUS_BANDS)] - fixed.wait[age];

	return here > later ? here : later;
}

/*
 * The curve of the pages of a class: the share of those seen at each age that were
 * used again there; what became of the forgotten ones after that does not count
 * against it.  Then what they are worth at each age, as in janus_worth_of_bands but
 * with every age as a possible end: the points of (time, uses) left at each age,
 * seen from the last one, make a line that only bends to one side.
 */
static void
janus_learn_class(JanusTable *t, bool scanned)
{
	const Floats most = {JANUS_EFFECT_MAX, JANUS_EFFECT_MAX, JANUS_EFFECT_MAX, JANUS_EFFECT_MAX};
	float		rate[JANUS_AGES],
				left[JANUS_AGES + 1],
				time[JANUS_AGES + 1],
				worth[JANUS_AGES],
				got_here = 0;
	int			corner[JANUS_AGES + 1],
				n = 0;
	const Bands before = t->rate;
	Bands		band_left,
				band_time,
				of_bands;

	for (int i = JANUS_AGES - 1; i >= 0; i--)
	{
		const float share = fixed.age_units[i] / (JANUS_PRIOR_SCAN * JANUS_TURN),
					prior = scanned && share < JANUS_PRIOR_SHARE ? share : JANUS_PRIOR_SHARE;
		float		r;

		got_here += t->back[i] + t->lost[i];
		/* half an age too much for a page seen waiting in it: with less, more reads */
		r = log1pf(-(t->back[i] + JANUS_PRIOR_PAGES * prior) /
				   (got_here - t->lost[i] / 2 + JANUS_PRIOR_PAGES));
		rate[i] = JANUS_LOG2_E * (r > -17 ? r : -17);
		got_here -= t->again[i];
		t->back[i] *= JANUS_LEARN_KEEP;
		t->lost[i] *= JANUS_LEARN_KEEP;
		t->again[i] *= JANUS_LEARN_KEEP;
	}
	for (int b = 0; b < JANUS_BANDS; b++)
	{
		float		sum = 0,
					spent = 0,
					before = 1,
					begun = 0;

		for (int i = janus_first_age[b]; i < janus_first_age[b + 1]; i++)
		{
			float		after;

			sum += rate[i];
			after = exp2f(sum);
			spent += (before + after) / 2 * fixed.age_units[i];
			before = after;
		}
		t->rate.v[b / 4][b % 4] = sum;
		t->spent.v[b / 4][b % 4] = log2f(spent / fixed.band_time[b]);
		for (int i = janus_first_age[b]; i < janus_first_age[b + 1]; i++)
		{
			/* the last band has no end, and counts by the time */
			const float share = b < JANUS_BANDS - 1 ? rate[i] / sum :
				fixed.age_units[i] / fixed.band_time[b];

			t->begun[i] = begun;
			t->by_unit[i] = share / fixed.age_units[i];
			begun += share;
		}
	}
	left[0] = 1;
	for (int i = 0; i < JANUS_AGES; i++)
		left[i + 1] = left[i] * exp2f(rate[i]);
	time[JANUS_AGES] = 0;
	corner[n++] = JANUS_AGES;
	for (int i = JANUS_AGES - 1; i >= 0; i--)
	{
		time[i] = time[i + 1] + (left[i] + left[i + 1]) / 2 * fixed.age_units[i];
		while (n > 1 && (left[i] - left[corner[n - 1]]) * (time[i] - time[corner[n - 2]]) <=
			   (left[i] - left[corner[n - 2]]) * (time[i] - time[corner[n - 1]]))
			n--;
		worth[i] = log2f((left[i] - left[corner[n - 1]]) / (time[i] - time[corner[n - 1]] + 1e-30f) + 1e-12f);
		corner[n++] = i;
	}
	for (int half = 0; half < 2; half++)
	{
		const Floats least = {-86, -86, -86, -86};

		band_left.v[half] = janus_exp2(janus_most(t->rate.v[half], least));
		band_time.v[half] = fixed.band_units.v[half] * janus_exp2(janus_most(t->spent.v[half], least));
	}
	of_bands = janus_worth_of_bands(band_left, band_time);
	for (int b = 0; b < JANUS_BANDS; b++)
		t->start[b] = (int16) (256 * (worth[janus_first_age[b]] - of_bands.v[b / 4][b % 4]));
	for (int i = 0; i < JANUS_AGES; i++)
		t->shape[i] = (int16) (256 * (worth[i] - worth[janus_first_age[fixed.band[i]]]));
	/* the signals learned what to add to the curve before: the sum stays as it was */
	if (before.v[0][0] != 0)
		for (int half = 0; half < 2; half++)
		{
			const Floats change = janus_log2(t->rate.v[half] / before.v[half]) / JANUS_SIGNALS;

			for (int row = 0; row < JANUS_ROWS; row++)
				t->row[row].effect.v[half] -= change;
		}
	for (int row = 0; row < JANUS_ROWS; row++)
	{
		Bands	   *const effect = &t->row[row].effect;
		Bands		now;

		for (int half = 0; half < 2; half++)
		{
			effect->v[half] = janus_most(janus_least(effect->v[half], most), -most);
			now.v[half] = effect->v[half] * JANUS_CAUTION;
		}
		t->effect[row] = janus_shorts(now);
	}
}

/*
 * The table learns; the caller has its lock.  The notes are drawn again only when it
 * knows much more than before.
 */
static void
janus_learn_table(uint32 slot, uint32 now)
{
	JanusPlace *place = &janus->place[slot].p;

	for (int class = JANUS_ONCE; class <= JANUS_CLASSES; class++)
		janus_learn_class(&JanusLearned[slot][class - 1], class == JANUS_SCANNED);
	place->all_news += pg_atomic_exchange_u32(&place->news, 0);
	if (place->all_news >= place->grown_news)
	{
		place->grown_news = place->all_news + place->all_news / JANUS_GROWTH + 1;
		pg_atomic_write_u32(&place->version, pg_atomic_read_u32(&place->version) + 1);
	}
	pg_atomic_write_u32(&place->learned_at, now);
}

/*
 * What is learned from a page that nobody used from one age to another (units since
 * the use in its word), and that was used then, or not.  In each band of ages that
 * it went through, the signals and the rate foresaw so many uses, and there was one
 * at the end, or none.  The effect of each value of a signal takes a step to the side
 * of the difference: a smaller one, the more was foreseen with that value until now.
 *
 * Of a band that it did not go all through, counts the share of the uses that the
 * curve of the table has in those ages.  It is taught as soon as it is over: if only
 * the uses were, and the waits when their band ends, a table would seem to be used
 * much more than it is, for some turns, whenever something changes.
 *
 * A use counts as one somewhere in what was left of its band: of two pages that are
 * always used again, at the start of a band or at its end, one is as sure as the
 * other.  With h uses foreseen there, that one stands for 1 - h / (e^h - 1) of them,
 * from h / 2 up to 1; the quotient below is the same up to h^2, and never over 1.
 * The last band has no end, and counts by the time.
 *
 * Pages used again soon are many and say little: only some of them teach, each for
 * all.
 *
 * If another process is teaching the same table, or reads its curves, the lesson is
 * lost, a use or a wait alike.
 */
static void
janus_learn(JanusWord word, uint32 from, uint32 until, bool used, uint32 now)
{
	const int	age = janus_age(until),
				from_age = janus_age(from),
				first = fixed.band[from_age],
				last = fixed.band[age],
				skip = fixed.skip[last];
	const bool	rest = used && last < JANUS_BANDS - 1;
	const float weight = (float) (1 << skip);
	const Floats least = weight * JANUS_STEP_USES - (Floats) {0},
				limit = JANUS_STEP_USES_MAX - (Floats) {0},
				four = {4, 4, 4, 4},
				one = {1, 1, 1, 1};
	float		before,			/* share of its first band, and of the last one */
				after;
	JanusTable *t;
	JanusRow   *row[JANUS_SIGNALS];
	uint32		number[JANUS_SIGNALS];
	JanusPlace *place = &janus->place[word.table].p;
	const uint32 lesson = used ? JANUS_WAITS_NEWS : 1;

	/* when a page that a scan is coming to is used was known */
	if (word.class == JANUS_WANTED || (until == from && !used))
		return;
	/* with enough of them, the table draws its curves again */
	if (pg_atomic_fetch_add_u32(&place->news, lesson) + lesson >= fixed.enough_news &&
		((now - pg_atomic_read_u32(&place->learned_at)) & JANUS_TIME_MASK) >= JANUS_LEARN_UNITS &&
		LWLockConditionalAcquire(&place->lock, LW_EXCLUSIVE))
	{
		if (pg_atomic_read_u32(&place->news) >= fixed.enough_news)
			janus_learn_table(word.table, now);
		LWLockRelease(&place->lock);
	}
	if (skip > 0 && (process.chance = process.chance * 1103515245 + 12345) >> (32 - skip) != 0)
		return;
	if (!LWLockConditionalAcquire(&place->lock, LW_EXCLUSIVE))
		return;
	t = janus_table(word);
	if (used || from_age != age)
	{
		(used ? t->back : t->lost)[age] += weight;
		if (from > 0)
			t->again[from_age] += weight;
	}
	before = t->begun[from_age] + t->by_unit[from_age] * (float) (from - fixed.age_start[from_age]);
	after = t->begun[age] + t->by_unit[age] * (float) (until - fixed.age_start[age]);
	janus_rows(word, number);
	for (int s = 0; s < JANUS_SIGNALS; s++)
		row[s] = &t->row[number[s]];
	for (int half = first / 4; half <= last / 4; half++)
	{
		const Floats here = fixed.here[last].v[half];
		Floats		bands = fixed.passed[last].v[half] - fixed.passed[first].v[half],
					sum = row[0]->effect.v[half],
					uses,
					foreseen,
					step;

		for (int s = 1; s < JANUS_SIGNALS; s++)
			sum += row[s]->effect.v[half];
		uses = janus_exp2_lines(sum) * t->rate.v[half];	/* of each band */
		if (!rest || first < last)
			bands -= fixed.here[first].v[half] * before;
		if (!rest)
			bands += here * after;
		foreseen = uses * bands;
		if (rest)
		{
			const Floats h = uses * here * (first < last ? 1 : 1 - before);

			foreseen += janus_least((12 * h + h * h) / (24 + 6 * h + h * h), one);
		}
		foreseen = janus_least(foreseen, four);
		step = JANUS_STEP * weight * (here * (used ? -JANUS_LOG2_E : 0) - foreseen);
		foreseen *= weight;
		for (int s = 0; s < JANUS_SIGNALS; s++)
		{
			const Floats seen = janus_least(row[s]->foreseen.v[half] + foreseen, limit);

			row[s]->foreseen.v[half] = seen;
			row[s]->effect.v[half] += step / (seen + least);
		}
	}
	LWLockRelease(&place->lock);
}

/*-------------------------------------------------------------------------
 * The pages that left
 *-------------------------------------------------------------------------
 */

/* the set of a page, and its name there */
static inline uint32
janus_gone_set(uint64 hash)
{
	return ((hash >> 32) * fixed.ngone) >> 32;
}

static inline uint16
janus_gone_tag(uint64 hash)
{
	return (uint16) hash | 1;
}

/* the age that a page visited now had when it was visited before, one turn ago */
static inline uint32
janus_visit_before(uint32 units)
{
	return units > JANUS_TURN ? units - JANUS_TURN : 0;
}

/* the age of the page of a place when it was visited, 0 if it was used since */
static inline uint32
janus_visited_at(uint32 place, uint32 units, uint32 now)
{
	const uint64 clock = pg_atomic_read_u64(&janus->clock);
	const uint32 visited = clock % NBuffers,
				ago = visited >= place ? visited - place : visited + NBuffers - place;	/* clocks */
	uint32		since;

	if (clock <= ago)
		return 0;
	since = now - (uint32) ((clock - ago) * JANUS_TURN / NBuffers);
	return since < units ? units - since : 0;
}

/* what a page that left teaches, of its wait since then, or since its last visit */
static void
janus_gone_learn(JanusWord word, uint32 left_at, uint32 visited, bool used, uint32 now)
{
	const uint32 left = janus_since(left_at, word.time);
	const uint32 until = janus_since(now, word.time);
	const uint32 from = Max(visited, left);

	/* another process may have seen a later time than this one */
	if (from <= until)
		janus_learn(word, from, until, used, now);
}

/* its place is used again, or was taken by another page: the wait is over */
static void
janus_gone_ends(uint32 set, int i, JanusWord word, uint32 left_at, bool used, uint32 now)
{
	janus_gone_learn(word, left_at,
					 janus_visited_at(set * JANUS_WAYS + i, janus_since(now, word.time), now),
					 used, now);
}

/* one that left so long ago is forgotten, before its time goes all around */
static void
janus_gone_visit(uint32 place, uint32 now)
{
	JanusGone  *g = &JanusGones[place / JANUS_WAYS];
	const int	i = place % JANUS_WAYS;
	JanusWord	word;
	uint16		left_at;
	uint32		units;
	bool		waits;

	SpinLockAcquire(&g->lock);
	word = g->word[i];
	left_at = g->left[i];
	waits = g->tag[i] != 0;
	units = janus_since(now, word.time);
	if (units > JANUS_OLDEST)
		g->tag[i] = 0;
	SpinLockRelease(&g->lock);

	if (waits)
		janus_gone_learn(word, left_at, janus_visit_before(units), false, now);
}

/* The page is used again: what is remembered of it, or nothing. */
static JanusWord
janus_gone_back(uint64 hash, uint32 now)
{
	const uint32 set = janus_gone_set(hash);
	const uint16 name = janus_gone_tag(hash);
	JanusGone  *g = &JanusGones[set];
	JanusWord	past = {0};
	uint16		left_at = 0;
	int			i;

	SpinLockAcquire(&g->lock);
	for (i = 0; i < JANUS_WAYS && g->tag[i] != name; i++)
		;
	if (i < JANUS_WAYS)
	{
		past = g->word[i];
		left_at = g->left[i];
		g->tag[i] = 0;
	}
	SpinLockRelease(&g->lock);

	if (i < JANUS_WAYS)
	{
		janus_gone_ends(set, i, past, left_at, true, now);
		/* after a turn, its uses count but it is a new page */
		past.class = janus_since(now, left_at) <= JANUS_TURN ? JANUS_FEW : JANUS_NONE;
	}
	return past;
}

/*
 * The page leaves, and takes the place of the one that left first.  Not one that a
 * scan is coming to, which would teach nothing.
 */
static void
janus_gone_add(uint64 hash, JanusWord word, uint32 now)
{
	const uint32 set = janus_gone_set(hash);
	JanusGone  *g = &JanusGones[set];
	JanusWord	out;
	uint16		out_left;
	bool		waited;
	uint32		longest = 0;
	int			place = 0;

	if (word.class == JANUS_WANTED)
		return;

	SpinLockAcquire(&g->lock);
	for (int i = 0; i < JANUS_WAYS; i++)
	{
		const uint32 since = g->tag[i] != 0 ? janus_since(now, g->left[i]) : JANUS_TIME_MASK + 1;

		if (since > longest)
		{
			longest = since;
			place = i;
		}
	}
	waited = g->tag[place] != 0;
	out = g->word[place];
	out_left = g->left[place];
	g->word[place] = word;
	g->tag[place] = janus_gone_tag(hash);
	g->left[place] = now & JANUS_TIME_MASK;
	SpinLockRelease(&g->lock);

	if (waited)
		janus_gone_ends(set, place, out, out_left, false, now);
}

/*-------------------------------------------------------------------------
 * The clock
 *-------------------------------------------------------------------------
 */

/*
 * With each step of the clock, the page of one buffer is visited, and one of those
 * that left, all of them in turns.  One that waits teaches then, not only when its
 * wait is over: the pages that nobody uses would teach too late, or never.
 */
static void
janus_visit(uint32 place, uint32 now)
{
	JanusWord	word;
	uint32		units;

	if (place < fixed.ngone * JANUS_WAYS)
		janus_gone_visit(place, now);
	word.all = pg_atomic_read_u64(&JanusWords[place]);
	if (word.all == 0)
		return;
	units = janus_since(now, word.time);
	janus_learn(word, janus_visit_before(units), units, false, now);
	if (units > JANUS_OLDEST)
	{
		/* its time stays behind, or it would go all around and the page be new again */
		const uint16 before = word.time;
		uint64		old = word.all;

		word.time = (uint16) (now - JANUS_OLDEST);
		if (pg_atomic_compare_exchange_u64(&JanusWords[place], &old, word.all))
		{
			JanusLook	look = {.all = pg_atomic_read_u64(&JanusLooks[place])};
			uint64		old_look = look.all;

			/* what was seen is still so; if a search wrote it now, it looks again */
			if (look.seen == before)
			{
				look.seen = word.time;
				(void) pg_atomic_compare_exchange_u64(&JanusLooks[place], &old_look, look.all);
			}
		}
	}
}

/* the time moves each time that a buffer is given to another page */
static uint32
janus_tick(void)
{
	const uint64 clock = pg_atomic_add_fetch_u64(&janus->clock, 1);
	const uint32 now = (uint32) (clock * JANUS_TURN / NBuffers);
	uint32		seen = janus_now();

	/* another process may be ahead; the time never goes back */
	while ((int32) (now - seen) > 0 &&
		   !pg_atomic_compare_exchange_u32(&janus->now, &seen, now))
		;
	if ((int32) (now - pg_atomic_read_u32(&janus->rate_now)) >= JANUS_RATE_UNITS)
		janus_measure_rate(now);
	janus_visit(clock % NBuffers, now);
	return now;
}

/* what the last victims were worth */
static inline int
janus_level(void)
{
	return (int) pg_atomic_read_u32(&janus->level);
}

/*-------------------------------------------------------------------------
 * What a page is worth now
 *-------------------------------------------------------------------------
 */

/*
 * What a page is worth to the table scans that run and still have to read it: one
 * use in the time until the first of them comes to it, *units.  JANUS_NO_SCAN: none
 * will.  The scan by which reader reads it now does not count.
 */
static int
janus_promised(const BufferTag *tag, uint32 slot, ProcNumber reader, uint32 *units)
{
	const RelFileLocator rlocator = BufTagGetRelFileLocator(tag);
	JanusOutlook o;
	float		left;

	/* scans read only the main fork */
	if (tag->forkNum != MAIN_FORKNUM)
		return JANUS_NO_SCAN;
	o = janus_scan_outlook(&rlocator, slot, tag->blockNum, reader);
	if (!o.wanted)
		return JANUS_NO_SCAN;
	left = o.reading ? 1 : (float) o.next * janus_float(pg_atomic_read_u32(&janus->rate));
	left = left < 1 ? 1 : left < JANUS_WAIT_MAX * 64 ? left : JANUS_WAIT_MAX * 64;
	*units = (uint32) left;
	/* the logarithm, with a line between two powers of 2 */
	return (127 << 8) - ((int32) janus_bits(left) >> 15);
}

/* the same, of the page that the table scan of this process reads now */
static void
janus_ask(const BufferTag *tag, uint32 slot)
{
	const RelFileLocator rlocator = BufTagGetRelFileLocator(tag);
	uint32		units;

	if (process.scan_blocks == tag->blockNum >> JANUS_ASK_SHIFT &&
		RelFileLocatorEquals(process.scan_rel, rlocator) &&
		tag->forkNum == MAIN_FORKNUM)
		return;
	process.scan_rel = rlocator;
	process.scan_blocks = tag->blockNum >> JANUS_ASK_SHIFT;
	process.promised = janus_promised(tag, slot, MyProcNumber, &units);
	process.learned = JANUS_NOT_ASKED;
}

/* the class of a page that a table scan reads */
static inline uint32
janus_class_by_scan(const BufferTag *tag, uint32 slot)
{
	janus_ask(tag, slot);
	return process.promised > JANUS_NO_SCAN ? JANUS_WANTED : JANUS_SCANNED;
}

/*
 * A page is worth the greater of what it is to the scans and what its table learned,
 * with a little more if it is dirty.  The word is not 0.
 *
 * The buffer is not pinned: if another page takes it now, a wrong number is noted
 * for a buffer that is not the next victim anyway, and that is looked at again.
 */
static pg_noinline int
janus_look_again(uint32 buf, JanusWord word, uint32 now)
{
	BufferDesc *desc = GetBufferDescriptor(buf);
	const BufferTag tag = desc->tag;
	JanusLook	look = {.all = pg_atomic_read_u64(&JanusLooks[buf])};
	JanusNote	note;
	const uint32 slot = word.table;
	JanusPlace *place = &janus->place[slot].p;
	const JanusTable *t = janus_table(word);
	const uint32 units = janus_since(now, word.time);
	const int	enough = (janus_level() >> 4) + JANUS_MARGIN,
				age = janus_age(units);
	uint32		next = fixed.age_start[age + 1],	/* when it may be worth little */
				left = 0;
	const int	promised = janus_promised(&tag, slot, JANUS_NO_READER, &left);
	int			worth;

	if (promised > enough)
	{
		/* what the table learned does not matter: no version is 0, so the note is drawn when it does */
		if (look.seen != word.time)
			look.version = 0;
		look.seen = word.time;
		look.worth = promised;
		look.due = (uint16) (now + Min(left, JANUS_WAIT_MAX));
		pg_atomic_write_u64(&JanusLooks[buf], look.all);
		return promised;
	}

	/* the look that says whose note it is was read before, and is written after it */
	pg_read_barrier();
	note = JanusNotes[buf];

	/*
	 * The lock is needed for a new note only: a curve does not move much.  Nobody
	 * waits for it here.  While the table learns, the note of the version before is
	 * still good; a page without one gets a note from what can be read now, and no
	 * version is 0, so it is drawn again at the next look.
	 */
	if (look.seen != word.time ||
		look.version != (uint16) pg_atomic_read_u32(&place->version))
	{
		if (LWLockConditionalAcquire(&place->lock, LW_SHARED))
		{
			janus_draw(t, word, &note);
			look.version = (uint16) pg_atomic_read_u32(&place->version);
			LWLockRelease(&place->lock);
		}
		else if (look.seen != word.time || look.version == 0)
		{
			janus_draw(t, word, &note);
			look.version = 0;
		}
		look.seen = word.time;
		/* not over the note of a page that came or was used meanwhile */
		if (pg_atomic_read_u64(&JanusWords[buf]) == word.all)
			JanusNotes[buf] = note;
		else
			look.version = 0;
		pg_write_barrier();
	}
	worth = janus_worth_at(t, &note, age) +
		(pg_atomic_read_u64(&desc->state) & BM_DIRTY ? JANUS_DIRTY : 0);
	if (promised > worth)
	{
		worth = promised;
		next = Min(units + left, next);
	}
	else
	{
		/* the first later band where it starts with little */
		const Shorts little = note.v <= (int16) enough;
		const uint32 band = fixed.band[age],
					bands = (janus_mask(little) | 1U << JANUS_BANDS) & -2U << band,
					before = pg_rightmost_one_pos32(bands) - 1;
		const uint32 start = fixed.band_start[worth > enough ? before : band];

		next = Max(start, next);
	}
	look.worth = worth;
	next -= units;
	look.due = (uint16) (now + Min(next, JANUS_WAIT_MAX));
	pg_atomic_write_u64(&JanusLooks[buf], look.all);
	return worth;
}

/* what the page of the buffer is worth now, a power of 2 in 1/256 */
static inline int
janus_look(uint32 buf, JanusWord word, uint32 now)
{
	const JanusLook look = {.all = pg_atomic_read_u64(&JanusLooks[buf])};

	if (look.seen == word.time && (int16) (look.due - now) > 0)
		return look.worth;
	return janus_look_again(buf, word, now);
}

/*-------------------------------------------------------------------------
 * Victims
 *-------------------------------------------------------------------------
 */

/* the list, while this process has it, and where it comes from */
static JanusKeptList kept;
static uint32 kept_from = 0;

/* the flag of a list; if all are busy, false */
static bool
janus_lock_kept(void)
{
	for (int tries = 0; tries < JANUS_KEPT_LISTS; tries++)
	{
		if (pg_atomic_test_set_flag(&janus->kept[kept_from].busy))
			return true;
		kept_from = (kept_from + (MyProcNumber | 1)) % JANUS_KEPT_LISTS;	/* to all of them */
	}
	return false;
}

static void
janus_take_kept(void)
{
	kept.n = 0;
	if (janus_lock_kept())
	{
		JanusKeptShared *from = &janus->kept[kept_from];

		kept = from->list;
		from->list.n = 0;
		pg_atomic_clear_flag(&from->busy);
	}
}

/* one more page to compare: the ones worth the least are kept, in any order */
static void
janus_offer(JanusKeptList *list, JanusKept page)
{
	int			best = 0;

	for (int i = 0; i < list->n; i++)
	{
		if (list->page[i].buf == page.buf)
			return;
		if (list->page[i].worth > list->page[best].worth)
			best = i;
	}
	if (list->n < JANUS_KEPT)
		best = list->n++;
	else if (list->page[best].worth <= page.worth)
		return;
	list->page[best] = page;
}

/* it may change at any moment */
static inline bool
janus_is_dirty(const JanusKept *page)
{
	return (pg_atomic_read_u64(&GetBufferDescriptor(page->buf)->state) & BM_DIRTY) != 0;
}

/* are so many of the next victims dirty that the background writer has to write some? */
static bool
janus_wants_cleaner(const JanusKeptList *list)
{
	int			dirty = 0;

	for (int i = 0; i < list->n; i++)
		dirty += janus_is_dirty(&list->page[i]);
	return dirty >= JANUS_WAKE;
}

/*
 * Nothing to do if it does not sleep: it looks at the lists before it does.  If it
 * misses one that is given back at that moment, the next load wakes it up.
 */
static void
janus_wake_cleaner(void)
{
	uint32		cleaner;

	if (pg_atomic_read_u32(&janus->cleaner) == (uint32) INVALID_PROC_NUMBER ||
		!janus_wants_cleaner(&kept))
		return;
	cleaner = pg_atomic_exchange_u32(&janus->cleaner, (uint32) INVALID_PROC_NUMBER);
	/* as in StrategyGetBuffer(), at worst this is the latch of some other process */
	if (cleaner != (uint32) INVALID_PROC_NUMBER)
		SetLatch(&GetPGProcByNumber((ProcNumber) cleaner)->procLatch);
}

/* the worst ones, if other searches gave theirs back meanwhile */
static void
janus_give_kept(void)
{
	if (janus_lock_kept())
	{
		JanusKeptShared *to = &janus->kept[kept_from];

		if (to->list.n == 0)
			to->list = kept;
		else
			for (int i = 0; i < kept.n; i++)
				janus_offer(&to->list, kept.page[i]);
		pg_atomic_clear_flag(&to->busy);
		janus_wake_cleaner();
	}
}

static inline int
janus_kept_limit(void)
{
	int			limit = PG_INT32_MIN;

	if (kept.n < JANUS_KEPT)
		return PG_INT32_MAX;
	for (int i = 0; i < JANUS_KEPT; i++)
		limit = Max(kept.page[i].worth, limit);
	return limit;
}

/*
 * The one worth the least of the clean ones, or of all if none is clean: who loads a
 * page does not wait for a write, and the background writer writes the dirty ones
 * meanwhile.
 */
static inline int
janus_worst_kept(void)
{
	int			worst = 0;
	bool		dirty = janus_is_dirty(&kept.page[0]);

	for (int i = 1; i < kept.n; i++)
	{
		const bool	this = janus_is_dirty(&kept.page[i]);

		if (this == dirty ? kept.page[i].worth < kept.page[worst].worth : dirty)
		{
			worst = i;
			dirty = this;
		}
	}
	return worst;
}

/* what a page that leaves, or that would, is worth */
static inline void
janus_move_level(int worth)
{
	(void) pg_atomic_fetch_add_u32(&janus->level, (worth * 16 - janus_level()) >> JANUS_LEVEL_SHIFT);
}

/*
 * The next one of the kept pages to leave, or -1: the one worth the least now.  Since
 * they were looked at, scans may have started or passed, and tables learned.  So the
 * worst one is looked at again, and is the one if it is not worth more than it seemed;
 * at most, all of them are looked at.
 */
static int
janus_next_out(void)
{
	const uint32 now = janus_now();
	uint32		looked = 0;		/* a bit for each one */

	while (kept.n > 0)
	{
		const int	worst = janus_worst_kept();
		JanusKept  *k = &kept.page[worst];
		const int	seemed = k->worth;

		if (pg_atomic_read_u64(&JanusWords[k->buf]) != k->word)
		{
			/* used since, or gone */
			*k = kept.page[--kept.n];
			continue;
		}
		if ((looked >> worst & 1) == 0)
			k->worth = janus_look_again(k->buf, (JanusWord) {.all = k->word}, now);
		looked |= 1U << worst;
		if (k->worth <= seemed)
		{
			return worst;
		}
	}
	return -1;
}

/*
 * A buffer without a page of the competition, on the way of the hand: true if it is
 * the victim, because a ring left it and nobody used it since.  It goes when the hand
 * comes again.
 */
static bool
janus_was_left(int32 buf)
{
	BufferDesc *desc = GetBufferDescriptor(buf);
	uint64		state = pg_atomic_read_u64(&desc->state);

	/* those of the stack are taken from there */
	if (BUF_STATE_GET_REFCOUNT(state) != 0 || (state & BM_LOCKED) || JanusIsEmpty[buf])
		return false;
	if (BUF_STATE_GET_USAGECOUNT(state) == 0)
		return true;
	/* if somebody changes the buffer now, it is in use */
	(void) pg_atomic_compare_exchange_u64(&desc->state, &state, state - BUF_USAGECOUNT_ONE);
	return false;
}

/* the hand did not look at the buffers after this place, if nobody claimed others since */
static inline void
janus_hand_back(uint64 claimed, uint64 place)
{
	if (place != claimed)
		(void) pg_atomic_compare_exchange_u64(&janus->hand, &claimed, place);
}

/*
 * Pages worth little are kept, among: the worst ones that the last searches saw, five
 * that entered a given number of loads ago and were not used since, and the next ones
 * of the hand.  If it comes to a buffer that a ring left, this is the victim, and is
 * returned; if not, -1.
 */
static int32
janus_search(int pages)
{
	const uint32 now = janus_now();
	const uint64 loads = pg_atomic_read_u64(&janus->loads);
	uint32		hand,
				list[JANUS_HAND_MAX + 1];
	uint64		place = pg_atomic_fetch_add_u64(&janus->hand, pages),
				end = place + pages,	/* the buffers claimed */
				places[JANUS_HAND_MAX + 1];
	int			n = 0,
				limit,
				looked = 0,
				found = 0;

	/* the kept ones, at their age now */
	for (int i = 0; i < kept.n; i++)
	{
		const JanusKept k = kept.page[i];

		if (pg_atomic_read_u64(&JanusWords[k.buf]) == k.word)
			kept.page[n++] = (JanusKept) {k.buf, janus_look(k.buf, (JanusWord) {.all = k.word}, now), k.word};
	}
	kept.n = n;
	for (int i = 0; i < JANUS_QUEUES; i++)
	{
		const uint32 ago = fixed.queue[i];
		uint64		entry;
		int32		buf;
		JanusWord	word;

		if (ago == 0 || loads < ago)
			continue;
		entry = pg_atomic_read_u64(&JanusEntered[(loads - ago) % NBuffers]);
		buf = entry >> 16;
		word.all = pg_atomic_read_u64(&JanusWords[buf]);
		if (word.all != 0 && word.time == (entry & JANUS_TIME_MASK))
			janus_offer(&kept, (JanusKept) {buf, janus_look(buf, word, now), word.all});
	}
	limit = janus_kept_limit();
	hand = place % NBuffers;
	/* most of the buffers have nothing to see yet */
	for (int seen = 0; seen < JANUS_HAND_MAX && looked < pages; seen++)
	{
		JanusLook	look;

		if (place == end)
		{
			/* some had no page: as many more */
			place = pg_atomic_fetch_add_u64(&janus->hand, pages - looked);
			end = place + pages - looked;
			hand = place % NBuffers;
		}
		look.all = pg_atomic_read_u64(&JanusLooks[hand]);
		list[found] = hand;
		places[found] = place++;
		found += ((int16) (look.due - now) <= 0) | (look.worth < limit);
		looked += pg_atomic_read_u64(&JanusWords[hand]) != 0;
		hand = hand + 1 < NBuffers ? hand + 1 : 0;
	}
	janus_hand_back(end, place);
	for (int i = 0; i < found; i++)
	{
		const uint32 buf = list[i];
		const JanusWord word = {.all = pg_atomic_read_u64(&JanusWords[buf])};
		int			worth;

		if (word.all == 0)
		{
			if (janus_was_left(buf))
			{
				/* the next ones were not looked at */
				janus_hand_back(place, places[i] + 1);
				return buf;
			}
			continue;
		}
		worth = janus_look(buf, word, now);
		if (worth < limit)
		{
			janus_offer(&kept, (JanusKept) {buf, worth, word.all});
			limit = janus_kept_limit();
		}
	}
	return -1;
}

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

/*-------------------------------------------------------------------------
 * The buffers without a page
 *-------------------------------------------------------------------------
 */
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

BufferDesc *
janus_get_victim(uint64 *buf_state)
{
	BufferDesc *desc = NULL;
	int32		buf;
	int			worst;
	bool		searched = process.searched;

	process.searched = false;
	while ((buf = janus_empty_pop()) >= 0)
	{
		/* it may have a page again */
		if (pg_atomic_read_u64(&JanusWords[buf]) == 0 &&
			(desc = janus_pin(buf, buf_state)) != NULL)
			return desc;
	}

	janus_take_kept();

	/*
	 * Other processes may have taken the pages that were compared for this one, or
	 * use them now: then the hand goes on, but not for ever.
	 */
	for (int tries = 0; desc == NULL && tries < JANUS_TRIES; tries++)
	{
		buf = searched ? process.left : janus_search(JANUS_HAND);
		searched = false;
		if (buf >= 0 && pg_atomic_read_u64(&JanusWords[buf]) == 0)
			desc = janus_pin(buf, buf_state);
		while (desc == NULL && (worst = janus_next_out()) >= 0)
		{
			const JanusKept k = kept.page[worst];

			kept.page[worst] = kept.page[--kept.n];
			desc = janus_pin(k.buf, buf_state);
			/* the one of a page in use counts too, but not those of many tries */
			if (desc != NULL || tries == 0)
				janus_move_level(k.worth);
		}
	}
	janus_give_kept();
	return desc;
}

/* a page that only passes by a ring does not enter, but it takes a buffer now */
void
janus_victim_taken(void)
{
	if (process.in_ring)
		(void) janus_tick();
}

/* the background writer: it is going to sleep, and may be waked up, or it is awake */
void
janus_cleaner_sleeps(bool sleeps)
{
	pg_atomic_write_u32(&janus->cleaner, (uint32) (sleeps ? MyProcNumber : INVALID_PROC_NUMBER));
}

/*
 * The first dirty pages that would leave of one of the lists, if it has many of them.
 * Not all of them: the others may be used again before.  The next call begins with
 * the next list.
 */
int
janus_next_dirty(int *ids)
{
	static int	from = 0;

	for (int lists = 0; lists < JANUS_KEPT_LISTS; lists++)
	{
		/* no flag: while a search changes the list, its pages are still buffers */
		const JanusKeptList list = janus->kept[from].list;
		int			worth[JANUS_CLEAN];
		int			n = 0;

		from = (from + 1) % JANUS_KEPT_LISTS;
		if (!janus_wants_cleaner(&list))
			continue;
		for (int i = 0; i < list.n; i++)
		{
			const JanusKept *page = &list.page[i];
			int			at;

			if (!janus_is_dirty(page) ||
				(n == JANUS_CLEAN && worth[n - 1] <= page->worth))
				continue;
			if (n < JANUS_CLEAN)
				n++;
			for (at = n - 1; at > 0 && worth[at - 1] > page->worth; at--)
			{
				worth[at] = worth[at - 1];
				ids[at] = ids[at - 1];
			}
			worth[at] = page->worth;
			ids[at] = page->buf;
		}
		return n;
	}
	return 0;
}

/*-------------------------------------------------------------------------
 * Loads and hits
 *-------------------------------------------------------------------------
 */

/*
 * What a page that a table scan reads has to be worth to enter: more than the one that
 * would leave for it, and than the last victims were.  If it enters, its victim is
 * already searched; most do not, so one search serves some of them.
 */
static int
janus_door(void)
{
	int			out = -1,
				least = JANUS_NO_SCAN;

	process.searched = true;
	process.left = -1;
	janus_take_kept();
	if (pg_atomic_add_fetch_u32(&janus->door_loads, 1) < JANUS_DOOR_LOADS)
		out = janus_next_out();
	if (out < 0)
	{
		pg_atomic_write_u32(&janus->door_loads, 0);
		process.left = janus_search(JANUS_DOOR_HAND);
		if (process.left < 0)
			out = janus_next_out();
	}
	/* a buffer that a ring left costs nothing */
	if (out >= 0)
	{
		janus_move_level(kept.page[out].worth);
		least = Max(kept.page[out].worth, janus_level() >> 4);
	}
	janus_give_kept();
	return least;
}

/* what a page used now is worth by its table */
static int
janus_learned(JanusWord word)
{
	const JanusTable *t = janus_table(word);
	LWLock	   *lock = &janus->place[word.table].p.lock;
	JanusNote	note;
	int			worth;

	LWLockAcquire(lock, LW_SHARED);
	janus_draw(t, word, &note);
	worth = janus_worth_at(t, &note, 0);
	LWLockRelease(lock);
	return worth;
}

/*
 * The page of a load by a table scan, with its ring.  It competes with the others
 * if there are free buffers, or if it is worth enough: to the scans still to come, or
 * by what its table learned.  If not, it only passes by the ring, and some of these
 * are remembered as if they had left: what the table learns from them is what lets
 * the next ones in.
 */
static bool
janus_scan_enters(const BufferTag *tag, uint32 slot, uint64 hash, uint32 now)
{
	int			least,
				learned;

	if (pg_atomic_read_u32(&janus->nempty) > 0)
		return true;
	least = janus_door();
	if (process.promised > least)
		return true;
	if (process.past.all != 0)
		learned = janus_learned(janus_use(tag, slot, process.past, now, process.scanned));
	else
	{
		if (process.learned == JANUS_NOT_ASKED)
			process.learned = janus_learned(janus_use(tag, slot, process.past, now, process.scanned));
		learned = process.learned;
	}
	if (learned > least && learned > JANUS_FLOOR)
		return true;
	if ((hash >> 16 & (JANUS_SCAN_SAMPLE - 1)) == 0)
		janus_gone_add(hash, janus_use(tag, slot, process.past, now, process.scanned), now);
	return false;
}

/* what is remembered of the page, and where it goes, before the victim */
bool
janus_before_load(const BufferTag *tag, int io_context)
{
	const uint32 now = janus_now();
	uint64		hash;

	janus_transaction(tag);
	/* a search made for a page that did not enter is not for this one */
	process.searched = false;
	process.scanned = JANUS_NONE;
	process.past.all = 0;
	process.in_ring = io_context == IOCONTEXT_VACUUM || io_context == IOCONTEXT_BULKWRITE;
	if (process.in_ring)
		return true;
	hash = janus_hash_page(tag);
	process.past = janus_gone_back(hash, now);
	if (io_context == IOCONTEXT_BULKREAD)
	{
		const uint32 slot = janus_table_place(tag->relNumber);

		process.scanned = janus_class_by_scan(tag, slot);
		process.in_ring = !janus_scan_enters(tag, slot, hash, now);
	}
	return process.in_ring;
}

void
janus_before_extend(const BufferTag *tag, int io_context)
{
	janus_transaction(tag);
	process.searched = false;
	process.scanned = JANUS_NONE;
	process.past.all = 0;
	process.in_ring = io_context == IOCONTEXT_BULKWRITE;
}

/*
 * The word of a page that was not competing until now.  Another process may have used
 * the page before this one got here, and then it competes already.
 */
static void
janus_enter(BufferDesc *buf, JanusWord past, uint32 scanned, uint32 now)
{
	const BufferTag *tag = &buf->tag;
	const JanusWord word = janus_use(tag, janus_table_place(tag->relNumber), past, now, scanned);
	const JanusLook look = {.seen = word.time - 1, .due = now};
	uint64		none = 0;

	if (!pg_atomic_compare_exchange_u64(&JanusWords[buf->buf_id], &none, word.all))
		return;
	pg_atomic_write_u64(&JanusLooks[buf->buf_id], look.all);
	janus_map_set(tag, true);
}

/* the last thing of an access: how much the page is used is a signal of the next one */
static inline void
janus_used(BufferDesc *buf, uint32 now)
{
	process.before.all = pg_atomic_read_u64(&JanusWords[buf->buf_id]);
	process.before_at = janus_since(now, process.before.time) == 0 ? process.before.time : now;
}

void
janus_on_new_page(BufferDesc *buf)
{
	uint32		now;

	if (process.in_ring)
		now = janus_now();
	else
	{
		uint64		load;

		now = janus_tick();
		load = pg_atomic_fetch_add_u64(&janus->loads, 1);
		pg_atomic_write_u64(&JanusEntered[load % NBuffers],
							(uint64) buf->buf_id << 16 | (now & JANUS_TIME_MASK));
		janus_enter(buf, process.past, process.scanned, now);
	}
	janus_used(buf, now);
}

uint64
janus_on_remove(BufferDesc *buf)
{
	const uint64 word = pg_atomic_exchange_u64(&JanusWords[buf->buf_id], 0);

	if (word != 0)
	{
		JanusLook	look = {.all = pg_atomic_read_u64(&JanusLooks[buf->buf_id])};

		janus_map_set(&buf->tag, false);
		look.due = janus_now();
		pg_atomic_write_u64(&JanusLooks[buf->buf_id], look.all);
	}
	return word;
}

void
janus_on_evicted(int buf_id, const BufferTag *tag, uint64 word_of_page)
{
	const JanusWord word = {.all = word_of_page};
	const uint32 now = janus_now();
	uint32		units;

	if (word.all == 0)
		return;
	units = janus_since(now, word.time);
	janus_learn(word, janus_visited_at(buf_id, units, now), units, false, now);
	janus_gone_add(janus_hash_page(tag), word, now);
}

/* a page that only passed by a ring is used again, by another scan or not */
static pg_noinline void
janus_on_ring_page(BufferDesc *buf, bool scan, uint32 now)
{
	const BufferTag *tag = &buf->tag;
	const uint64 hash = janus_hash_page(tag);
	JanusWord	past = {0};

	/* it may be remembered from when the ring brought it */
	if ((hash >> 16 & (JANUS_SCAN_SAMPLE - 1)) == 0)
		past = janus_gone_back(hash, now);
	/* a time of 0 would be one like any other */
	if (past.all == 0)
		past.time = now;
	past.class = JANUS_FEW;
	janus_enter(buf, past, scan ? janus_class_by_scan(tag, janus_table_place(tag->relNumber)) : JANUS_NONE, now);
}

/* the page is used again, and it counts */
static pg_noinline void
janus_on_use(BufferDesc *buf, JanusWord word, uint32 units, bool scan, uint32 now)
{
	const BufferTag *tag = &buf->tag;
	const uint32 slot = word.table;
	const JanusWord next = janus_use(tag, slot, word, now, scan ? janus_class_by_scan(tag, slot) : JANUS_NONE);
	uint64		old = word.all;

	/* of the uses at the same time, only one counts */
	if (!pg_atomic_compare_exchange_u64(&JanusWords[buf->buf_id], &old, next.all))
		return;
	janus_learn(word, janus_visited_at(buf->buf_id, units, now), units, true, now);
	/* its last scan may have been this one */
	if (scan)
	{
		JanusLook	look = {.all = pg_atomic_read_u64(&JanusLooks[buf->buf_id])};

		look.due = now;
		pg_atomic_write_u64(&JanusLooks[buf->buf_id], look.all);
	}
}

void
janus_on_hit(BufferDesc *buf, int io_context)
{
	const bool	scan = io_context == IOCONTEXT_BULKREAD;

	/* a VACUUM or a bulk load says nothing of who will use the page */
	const bool	counts = io_context != IOCONTEXT_VACUUM && io_context != IOCONTEXT_BULKWRITE;
	const JanusWord word = {.all = pg_atomic_read_u64(&JanusWords[buf->buf_id])};
	const uint32 now = janus_now();

	janus_transaction(&buf->tag);
	if (word.all != 0)
	{
		const uint32 units = janus_since(now, word.time);

		/* a table scan says nothing of a page that others use */
		if (units >= fixed.burst && counts && (!scan || word.class >= JANUS_SCANNED))
			janus_on_use(buf, word, units, scan, now);
	}
	else if (counts)
		janus_on_ring_page(buf, scan, now);
	janus_used(buf, now);
}
