/*-------------------------------------------------------------------------
 *
 * pbm_janus.c
 *	  JANUS: the buffer pool in two regions.
 *
 * Every page belongs to one of two regions, according to the kind of access
 * that brought it in:
 *
 *	S (scan):  its block group was wanted by registered sequential or bitmap
 *			   scans when it was read (see the admission below).
 *	P (point): everything else.
 *
 * janus_is_s[NBuffers] holds the region.  It is written when a page is loaded
 * (pin and mapping partition lock held), when a page is demoted from S to P
 * (pin held, under meta->slock) and when a page leaves the pool (buffer header
 * lock held, no other pin).  It is read without any lock (atomic entries,
 * pbm_janus_is_s()): a stale value only means one choice in the wrong region.
 *
 * Rule of the scan region: the one of PBM-G (pbm_evict.c).
 *
 * Admission to the scan region:
 *
 *	- Page of a bulk read (sequential scan of a large table): at least two
 *	  registered scans still want the block group and the second nearest one is
 *	  at most 3/4 of the pool away (pbm_bg_shared_soon()).  The nearest one is
 *	  normally the scan reading the page now, so this asks for another scan
 *	  close enough to find it.  Any other page of a bulk read stays in the
 *	  private ring of the scan, as in PostgreSQL.
 *	- Page read without a ring (a bitmap scan has none): any registered scan
 *	  still wants the block group.  Refused here it would go to the point
 *	  region, which does not know when the scans will use it.
 *
 * Any other page read without a ring goes to the point region.
 *
 * Rule of the point region: each page of P has a day on a calendar, the load
 * of P at which it should leave if nothing uses it before.  The time of P is
 * the number of pages loaded into it, so a hit takes neither a lock nor the
 * clock.
 *
 *	1. A new page (a new block of a relation too) enters seen once.  Accesses
 *	   within the next burst = max(16, NBuffers / 256) loads are one.
 *	2. A page that comes back soon after its eviction from P (a ghost of P, see
 *	   below) enters reused, with half of its uses, plus one.
 *	3. What is learned: for the pages of each table, of the same kind and class
 *	   of uses, at which age they are used again, counting those that had already
 *	   left.  From that, the score of each age: minus the logarithm of the best
 *	   rate of hits per time that keeping the page until a later age can give.  A
 *	   page leaves when the score of its age reaches the level of the calendar,
 *	   which follows the number of pages due.
 *	4. A victim is, in this order: a page on no day with usage_count 0 found by
 *	   the two round robin checks; the first page whose day has come, or a better
 *	   one of five pages that entered P NBuffers / 256, 64, 16, 4 and 1 loads ago
 *	   and were not used since (the queues take dirty pages); if no day has
 *	   come, the best of those five and of the first four pages to come.
 *
 * All the state of a page of P is one 64-bit word, janus_word[buf_id]:
 *
 *	(zone << 48) | (n << 6)				seen once, load number n
 *	(zone << 48) | (c << 6) | (u << 1) | 1	reused, c = loads, plus one, at its
 *										last access; u = uses, up to 31
 *
 * 0 = no page of P, or a page of a private strategy ring, which gets a word on
 * its first hit and no day.  The zone is how far the block was from the end of
 * its table (within NBuffers, NBuffers / 8, NBuffers / 64) and how many of the
 * two blocks on each side of it were in P, as a map of bits of the blocks of P
 * says (blocks of other 64 and collisions of the map only change the zone).
 * The kind of a page is its zone and whether it is dirty; its class of uses is
 * seen once, up to 1 use, 2 to 3, 4 to 9, or more.
 *
 * The curves of each of the 64 groups of tables (a hash of the relation) are
 * recomputed from the counts of the pages used again and of those forgotten,
 * one table at a time, by whoever loads a page and gets learn_lock; the others
 * go on.  A new table is computed at its first load.
 *
 * Target of S: the policy leaves a ghost of every page it evicts (one entry per
 * hash slot and region: a fingerprint of the tag and the eviction count of the
 * region).  A miss on a ghost no older than NBuffers evictions of its region
 * says that region was too small: the target moves towards it.  A ghost of S
 * counts only if the page would have fit: the pages of S plus the evictions
 * since it left are at most NBuffers.  Beside the ghosts of P, what the page
 * was when it left, until it comes back or another page takes the slot: it
 * teaches the curves.
 *
 * Concurrency of the calendar (pbm->calendar_lock):
 *
 *	1. A hit never takes it.  A page demoted from S by a hit is put in a queue
 *	   under a spinlock, and whoever next takes the lock gives it its day.
 *	2. One calendar, one lock.
 *	3. Order: calendar lock first, then buffer header, never the other way.  So a
 *	   page leaves the calendar after its header lock is released
 *	   (pbm_janus_forget()); until then, or until the buffer is reused, its word
 *	   is 0 and it is dropped from the calendar when met.
 *	4. No I/O under it: the background writer copies a short list of pages.
 *	5. A victim is pinned, not taken out: if it is not evicted after all, it is
 *	   still on the calendar.
 *	6. The curves are recomputed outside it.
 *
 * Background writer: it cleans the dirty pages among the next ones of the
 * calendar (pbm_janus_clean_list()), whatever their usage_count, which the
 * calendar does not use.
 *
 * src/backend/storage/buffer/pbm_janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "port/pg_bitutils.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"
#include "storage/spin.h"

#include <math.h>

pg_atomic_uint32 *janus_is_s = NULL;

/*
 * Ghosts: NBuffers entries for each region.  From the highest bit: fingerprint
 * (28 bits), a bit always set (an entry is never 0, the empty one), 3 bits not
 * used, and the stamp (32 bits).
 */
static pg_atomic_uint64 *janus_ghost = NULL;

#define JANUS_GHOST_SET			(UINT64CONST(1) << 35)
#define JANUS_GHOST_TAG_MASK	(UINT64CONST(0xFFFFFFF8) << 32)

#define JANUS_GHOST_SEED	UINT64CONST(0x4A414E5553)

/* State of the page of each buffer in P (see the top of the file) */
static pg_atomic_uint64 *janus_word = NULL;

/*
 * debug/janus only, never measured: which buffers hold a page that a private
 * ring brought (it may have no day), and how often the concurrent paths ran.
 */
static pg_atomic_uint32 *janus_debug_ring = NULL;
static pg_atomic_uint64 *janus_debug_count = NULL;
enum
{
	JD_FORGET, JD_DEMOTED, JD_CLEAN_LIST, JD_VICTIM, JD_NO_VICTIM, JD_GET_ANY,
	JD_COUNTS
};
#define JANUS_COUNT(n) pg_atomic_fetch_add_u64(&janus_debug_count[n], 1)

#define JANUS_MAX_USES			31
#define JANUS_WORD_SHIFT		6
#define JANUS_WORD_ZONE_SHIFT	48
#define JANUS_WORD_ONCE(n)		((uint64) (n) << JANUS_WORD_SHIFT)
#define JANUS_WORD_REUSED(c, u)	(JANUS_WORD_ONCE(c) | ((uint64) (u) << 1) | 1)
#define JANUS_IS_REUSED(word)	(((word) & 1) != 0)
#define JANUS_WORD_NUMBER(word) \
	(((word) & ((UINT64CONST(1) << JANUS_WORD_ZONE_SHIFT) - 1)) >> JANUS_WORD_SHIFT)
#define JANUS_WORD_ZONE(word)	((int) ((word) >> JANUS_WORD_ZONE_SHIFT))
#define JANUS_WORD_USES(word)	((int) (((word) >> 1) & 31))

/* The calendar: days, and how far ahead a page can be written */
#define JANUS_DAYS				4096
#define JANUS_DAYS_AHEAD		(JANUS_DAYS / 2)
#define JANUS_TURNS_AHEAD		8	/* those days are so many turns of the pool */
#define JANUS_DUE				256 /* pages due that the level aims at */
#define JANUS_DUE_DIV			8	/* or 1/8 of P, if P is small */
#define JANUS_LEVEL_STEP		16	/* of the level, for each page more or less */
#define JANUS_LEVEL_STEP_MAX	(JANUS_UNIT / 64)
#define JANUS_CHECKS			2	/* pages per victim whose day is computed
									 * again */
#define JANUS_DUE_MAX			64	/* pages due looked at per victim */
#define JANUS_EARLY_MAX			4	/* pages compared when no day has come */
#define JANUS_CLEAN_LOOK		4096	/* pages the background writer looks at */

/*
 * The curves.  An age is a number of loads of P: age 0 is up to 1/64 of the
 * pool, then 4 ages for each power of 2.  The scores are in units of 2^-20.
 */
#define JANUS_AGES				40
#define JANUS_UNIT_SHIFT		20
#define JANUS_UNIT				(1 << JANUS_UNIT_SHIFT)
#define JANUS_AGE_SHIFT			(JANUS_UNIT_SHIFT - 2)
#define JANUS_TABLES			64
#define JANUS_LEARN_DIV			8	/* each table learns up to 8 times while the
									 * pool is replaced */
#define JANUS_LEARN_NEWS		512 /* with so many pages used again or
									 * forgotten since, */
#define JANUS_NEWS_DIV			32	/* or 1/32 of a smaller pool */
#define JANUS_LEARN_KEEP		0.98	/* the past, each time */
#define JANUS_LEARN_PAGES		0.5f	/* a kind with fewer has no curve of
										 * its own */
#define JANUS_PRIOR_PAGES		8	/* with no data: as many pages, that come
									 * back */
#define JANUS_PRIOR_SHARE		0.2 /* in the same share at each age, as in an
									 * LRU */

#define JANUS_BURST				16	/* loads; more in a big pool */
#define JANUS_BURST_DIV			256
#define JANUS_FIRST_DIV			64	/* age 0 of the curves, in NBuffers */

/*
 * Kinds of page: the zone (4 distances to the end of the table by 4 numbers of
 * neighbours in P) and clean or dirty.  Classes of uses: up to 1, 2 to 3, 4 to
 * 9, more, and seen once.
 */
#define JANUS_DISTANCES			4
#define JANUS_ZONES				(4 * JANUS_DISTANCES)
#define JANUS_KINDS				(2 * JANUS_ZONES)
#define JANUS_CLASS_ONCE		4
#define JANUS_USE_CLASSES		5

/* the two blocks on each side, seen from the first of them */
#define JANUS_BESIDE			0x1B
#define JANUS_MAP_DIV			4	/* words of the map of P: 1/4 of the pool */

/* what one kind of page of one group of tables did (back, lost: floats) */
typedef struct JanusAges
{
	pg_atomic_uint32 back[JANUS_AGES],	/* pages used again at this age */
				lost[JANUS_AGES],	/* pages not used until this age, then
									 * forgotten */
				score[JANUS_AGES];	/* int32; higher: leaves first */
} JanusAges;

/* since its last use, a page of P that left; the ghost has its tag */
#define JANUS_LIFE_KNOWN		(UINT64CONST(1) << 63)
#define JANUS_LIFE(number, slot, class, uses) \
	((uint64) (uint32) (number) | (uint64) (slot) << 32 | \
	 (uint64) (class) << 40 | (uint64) (uses) << 48)
#define JANUS_LIFE_NUMBER(life) ((uint32) (life))
#define JANUS_LIFE_SLOT(life)	((int) (((life) >> 32) & 0xFF))
#define JANUS_LIFE_CLASS(life)	((int) (((life) >> 40) & 0xFF))
#define JANUS_LIFE_USES(life)	((int) (((life) >> 48) & 0xFF))

/* the place of a buffer in the lists of the calendar */
typedef struct JanusLink
{
	int32		next,
				prev;			/* under calendar_lock, as next */
	pg_atomic_uint32 day;		/* list the buffer is in, -1: none */
} JanusLink;

typedef struct JanusShared
{
	/* loads of P; read on every hit of P, so alone in its cache line */
	pg_atomic_uint64 loads;
	char		pad[PG_CACHE_LINE_SIZE - sizeof(pg_atomic_uint64)];

	/* the calendar (calendar_lock): lists of buffers, one for each day */
	int32		first[JANUS_DAYS],
				last[JANUS_DAYS];
	uint32		count[JANUS_DAYS];
	uint64		oldest,			/* no page is on an earlier day */
				today;
	int64		due,			/* pages on the days up to today */
				level;			/* the score at which a page should leave */
	uint32		check;			/* the last buffer checked */

	/* set at the start */
	uint64		day_loads,		/* loads that a day lasts */
				age_start[JANUS_AGES];
	double		age_loads[JANUS_AGES];	/* that an age lasts */

	/* the curves */
	pg_atomic_uint64 learn_at;	/* loads at which the next table learns */
	int			learn_next;		/* that table (learn_lock) */
	pg_atomic_uint32 news[JANUS_TABLES];	/* pages that came back or were
											 * forgotten */
	pg_atomic_uint32 seen[JANUS_TABLES];
	pg_atomic_uint32 last_block[JANUS_TABLES];	/* of those seen */

	/* buffers demoted from S, waiting for their day: a ring */
	slock_t		demoted_lock;
	pg_atomic_uint32 ndemoted;
	uint32		demoted_head;
} JanusShared;

static JanusShared *janus = NULL;
static JanusLink *janus_link = NULL;	/* NBuffers */
static JanusAges *janus_ages = NULL;	/* tables * kinds * classes */
static pg_atomic_uint64 *janus_lives = NULL;	/* NBuffers, as the ghosts of P */
static pg_atomic_uint64 *janus_map = NULL;	/* JANUS_MAP_WORDS */
static pg_atomic_uint32 *janus_first_ids = NULL;	/* ring of the last NBuffers
													 * loads of P: buf_id + 1 */
static int32 *janus_demoted_ids = NULL; /* NBuffers (demoted_lock) */
static uint8 *janus_demoted_queued = NULL;	/* NBuffers (demoted_lock) */

#define JANUS_FIRST_K		((uint32) Max(1, NBuffers / JANUS_FIRST_DIV))
#define JANUS_MAP_WORDS		((uint32) Max(1, NBuffers / JANUS_MAP_DIV))
#define JANUS_TABLE_AGES	(JANUS_KINDS * JANUS_USE_CLASSES)

static bool janus_on_miss(const BufferTag *tag, uint32 hashcode, bool ring,
						  int *p_uses);
static int	janus_age(uint64 loads);

void
pbm_janus_shmem_request(void)
{
	ShmemRequestStruct(.name = "PBM JANUS Regions",
					   .size = mul_size(sizeof(pg_atomic_uint32), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_is_s);
	ShmemRequestStruct(.name = "PBM JANUS Ghosts",
					   .size = mul_size(2 * sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_ghost);
	ShmemRequestStruct(.name = "PBM JANUS State",
					   .size = sizeof(JanusShared),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus);
	ShmemRequestStruct(.name = "PBM JANUS Page Words",
					   .size = mul_size(sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_word);
	ShmemRequestStruct(.name = "JANUS debug rings",
					   .size = NBuffers * sizeof(pg_atomic_uint32),
					   .ptr = (void **) &janus_debug_ring);
	ShmemRequestStruct(.name = "JANUS debug counts",
					   .size = JD_COUNTS * sizeof(pg_atomic_uint64),
					   .ptr = (void **) &janus_debug_count);
	ShmemRequestStruct(.name = "PBM JANUS Calendar",
					   .size = mul_size(sizeof(JanusLink), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_link);
	ShmemRequestStruct(.name = "PBM JANUS Curves",
					   .size = mul_size(sizeof(JanusAges),
										JANUS_TABLES * JANUS_TABLE_AGES),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_ages);
	ShmemRequestStruct(.name = "PBM JANUS Departed Pages",
					   .size = mul_size(sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_lives);
	ShmemRequestStruct(.name = "PBM JANUS Map",
					   .size = mul_size(sizeof(pg_atomic_uint64), JANUS_MAP_WORDS),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_map);
	ShmemRequestStruct(.name = "PBM JANUS First Visits",
					   .size = mul_size(sizeof(pg_atomic_uint32), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_first_ids);
	ShmemRequestStruct(.name = "PBM JANUS Demoted",
					   .size = mul_size(sizeof(int32) + sizeof(uint8), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_demoted_ids);
}

void
pbm_janus_shmem_init(void)
{
	uint64		loads = 0;

	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_is_s[i], 0);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);

	memset(janus, 0, sizeof(JanusShared));
	pg_atomic_init_u64(&janus->loads, 0);
	for (int i = 0; i < JANUS_DAYS; i++)
		janus->first[i] = janus->last[i] = -1;
	janus->day_loads = Max(1, JANUS_TURNS_AHEAD * (uint64) NBuffers / JANUS_DAYS_AHEAD);
	/* the least number of loads of each age: double, then halve the step */
	for (int age = 1; age < JANUS_AGES; age++)
	{
		uint64		step = 1;

		while (janus_age(loads + step) < age)
			step *= 2;
		for (; step > 0; step /= 2)
			if (janus_age(loads + step) < age)
				loads += step;
		janus->age_start[age] = loads + 1;
	}
	for (int i = 0; i < JANUS_AGES; i++)
		janus->age_loads[i] = JANUS_FIRST_K *
			(i == 0 ? 1 : exp2((i - 1) / 4) / 4);
	pg_atomic_init_u64(&janus->learn_at, 0);
	for (int i = 0; i < JANUS_TABLES; i++)
	{
		pg_atomic_init_u32(&janus->news[i], 0);
		pg_atomic_init_u32(&janus->seen[i], 0);
		pg_atomic_init_u32(&janus->last_block[i], 0);
	}
	SpinLockInit(&janus->demoted_lock);
	for (int i = 0; i < JD_COUNTS; i++)
		pg_atomic_init_u64(&janus_debug_count[i], 0);
	pg_atomic_init_u32(&janus->ndemoted, 0);

	for (int i = 0; i < NBuffers; i++)
	{
		pg_atomic_init_u64(&janus_word[i], 0);
		janus_link[i].next = janus_link[i].prev = -1;
		pg_atomic_init_u32(&janus_link[i].day, (uint32) -1);
		pg_atomic_init_u64(&janus_lives[i], 0);
		pg_atomic_init_u32(&janus_first_ids[i], 0);
		pg_atomic_init_u32(&janus_debug_ring[i], 0);
	}
	for (int64 i = 0; i < (int64) JANUS_TABLES * JANUS_TABLE_AGES; i++)
		for (int age = 0; age < JANUS_AGES; age++)
		{
			pg_atomic_init_u32(&janus_ages[i].back[age], 0);
			pg_atomic_init_u32(&janus_ages[i].lost[age], 0);
			pg_atomic_init_u32(&janus_ages[i].score[age], 0);
		}
	for (uint32 i = 0; i < JANUS_MAP_WORDS; i++)
		pg_atomic_init_u64(&janus_map[i], 0);
	janus_demoted_queued = (uint8 *) (janus_demoted_ids + NBuffers);
	memset(janus_demoted_queued, 0, NBuffers);

	pg_atomic_write_u64(&pbm->janus_target_x16,
						(uint64) NBuffers * 16 * PBM_JANUS_TARGET_PCT / 100);
}

/*-------------------------------------------------------------------------
 * The word of a page of P, its zone, and the curves
 *-------------------------------------------------------------------------
 */

static inline int
janus_table_slot(RelFileNumber relNumber)
{
	return murmurhash32(relNumber) % JANUS_TABLES;
}

/* the word of the map for the 64 blocks around this one */
static inline pg_atomic_uint64 *
janus_map_word(const BufferTag *tag)
{
	uint64		h = ((uint64) tag->relNumber << 32 | tag->blockNum / 64) *
		UINT64CONST(0x9E3779B97F4A7C15);

	return &janus_map[((h >> 32) * JANUS_MAP_WORDS) >> 32];
}

/* The page enters P or leaves it (main fork only) */
static inline void
janus_map_set(const BufferTag *tag, bool in_p)
{
	uint64		bit = UINT64CONST(1) << (tag->blockNum % 64);

	if (tag->forkNum != MAIN_FORKNUM)
		return;
	if (in_p)
		pg_atomic_fetch_or_u64(janus_map_word(tag), bit);
	else
		pg_atomic_fetch_and_u64(janus_map_word(tag), ~bit);
}

/*
 * The zone of a page, at the place it has in the word: how far the block is
 * from the end of its table (the highest block seen of its group of tables) and
 * how many of the blocks beside it are in P; those of another word of the map
 * count as out.
 */
static uint64
janus_zone(const BufferTag *tag)
{
	pg_atomic_uint32 *last_block;
	uint32		last;
	uint32		distance;
	uint32		bit;
	uint64		map;
	int			zone;
	int			beside;

	if (tag->forkNum != MAIN_FORKNUM)
		return 0;
	last_block = &janus->last_block[janus_table_slot(tag->relNumber)];
	last = pg_atomic_read_u32(last_block);
	while (tag->blockNum > last)
	{
		if (pg_atomic_compare_exchange_u32(last_block, &last, tag->blockNum))
			last = tag->blockNum;
	}
	distance = last - tag->blockNum;
	zone = (distance < (uint32) NBuffers) + (distance < (uint32) NBuffers / 8) +
		(distance < (uint32) NBuffers / 64);
	map = pg_atomic_read_u64(janus_map_word(tag));
	bit = tag->blockNum % 64;
	beside = pg_popcount64((bit >= 2 ? map >> (bit - 2) : map << (2 - bit)) &
						   JANUS_BESIDE);
	zone += Min(beside, 3) * JANUS_DISTANCES;
	return (uint64) zone << JANUS_WORD_ZONE_SHIFT;
}

/* the curve a page with this word belongs to, within its group of tables */
static inline int
janus_class(uint64 word, bool dirty)
{
	int			uses = JANUS_WORD_USES(word);

	return ((dirty ? JANUS_ZONES : 0) + JANUS_WORD_ZONE(word)) * JANUS_USE_CLASSES +
		(!JANUS_IS_REUSED(word) ? JANUS_CLASS_ONCE :
		 (uses >= 2) + (uses >= 4) + (uses >= 10));
}

static inline bool
janus_is_dirty(int buf_id)
{
	return (pg_atomic_read_u64(&GetBufferDescriptor(buf_id)->state) & BM_DIRTY) != 0;
}

static inline JanusAges *
janus_curve(int slot, int class)
{
	return &janus_ages[slot * JANUS_TABLE_AGES + class];
}

/* log2(x) in units of 2^-20, x > 0; linear between powers of 2 (error < 0.09) */
static inline int64
janus_log2(uint64 x)
{
	int			e = pg_leftmost_one_pos64(x);
	uint64		fraction = e <= JANUS_UNIT_SHIFT ?
		x << (JANUS_UNIT_SHIFT - e) : x >> (e - JANUS_UNIT_SHIFT);

	return ((int64) e << JANUS_UNIT_SHIFT) +
		(int64) (fraction & (JANUS_UNIT - 1));
}

/* the age of a page not used for 'loads' loads of P */
static int
janus_age(uint64 loads)
{
	const uint64 first = JANUS_FIRST_K;
	int64		age;

	if (loads <= first)
		return 0;
	age = ((janus_log2(loads) - janus_log2(first)) >> JANUS_AGE_SHIFT) + 1;
	return age < JANUS_AGES ? (int) age : JANUS_AGES - 1;
}

/* the floats of the curves are kept in 32-bit atomics */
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

/* add to a float kept in a 32-bit atomic */
static inline void
janus_count_one(pg_atomic_uint32 *count)
{
	uint32		old = pg_atomic_read_u32(count);

	while (!pg_atomic_compare_exchange_u32(count, &old,
										   janus_bits(janus_float(old) + 1.0f)))
		;
}

/* take a count to learn from it, and forget a little of the past */
static inline float
janus_count_take(pg_atomic_uint32 *count)
{
	uint32		old = pg_atomic_read_u32(count);

	while (old != 0 &&
		   !pg_atomic_compare_exchange_u32(count, &old,
										   janus_bits(janus_float(old) *
															(float) JANUS_LEARN_KEEP)))
		;
	return janus_float(old);
}

/* A page of P is used again */
static void
janus_came_back(int slot, int class, uint64 loads)
{
	janus_count_one(&janus_curve(slot, class)->back[janus_age(loads)]);
	pg_atomic_fetch_add_u32(&janus->news[slot], 1);
}

/* minus the logarithm of the rate, straight between powers of 2: only the order counts */
static inline int32
janus_rate_score(double rate)
{
	float		f = (float) rate;
	int32		bits;

	memcpy(&bits, &f, sizeof(bits));
	return (127 << JANUS_UNIT_SHIFT) - (bits >> (23 - JANUS_UNIT_SHIFT));
}

/*
 * The scores of one kind of page.  Of the pages that got to an age, some were
 * used again there ('back'); what became of the forgotten ones ('lost') after
 * they were forgotten does not count against it.  From each age on, a page kept
 * until a later one gives some hits for some time: the best rate of the two is
 * what it is worth.  'expected' is the share to assume with little data.
 *
 * With the time and the hits from each age to the last one as a point, the rate
 * between two ages is the slope between their points.  The best one from an age
 * goes to the next corner of the hull of the later points.
 */
static void
janus_learn_ages(const float *back, const float *lost, const double *expected,
				 int32 *score)
{
	double		share[JANUS_AGES],	/* used again at this age, of those that got
									 * to it */
				hits[JANUS_AGES + 1],	/* from this age on, for each page at
										 * the last one */
				time[JANUS_AGES + 1],
				left = 1,
				got_here = 0;
	int			corner[JANUS_AGES + 1],
				n = 0;

	for (int i = JANUS_AGES - 1; i >= 0; i--)
	{
		got_here += back[i] + lost[i];
		share[i] = (back[i] + JANUS_PRIOR_PAGES * expected[i]) /
			(got_here - lost[i] / 2 + JANUS_PRIOR_PAGES);
	}
	hits[JANUS_AGES] = time[JANUS_AGES] = 0;
	corner[n++] = JANUS_AGES;
	for (int i = JANUS_AGES - 1; i >= 0; i--)
	{
		left /= 1 - share[i];
		hits[i] = hits[i + 1] + left * share[i];
		time[i] = time[i + 1] + left * janus->age_loads[i] * (1 - share[i] / 2);
		while (n > 1 &&
			   (hits[i] - hits[corner[n - 1]]) * (time[i] - time[corner[n - 2]]) <=
			   (hits[i] - hits[corner[n - 2]]) * (time[i] - time[corner[n - 1]]))
			n--;
		score[i] = janus_rate_score((hits[i] - hits[corner[n - 1]]) /
									(time[i] - time[corner[n - 1]]));
		corner[n++] = i;
	}
}

/*
 * The curves of a group of tables (learn_lock held): a kind of page with little
 * data does as the whole group of the same class of uses.
 */
static void
janus_learn_table(int slot)
{
	for (int class = 0; class < JANUS_USE_CLASSES; class++)
	{
		double		expected[JANUS_AGES];
		double		got_here = 0;
		float		pages[JANUS_KINDS] = {0};
		float		none[JANUS_AGES] = {0};
		int32		table[JANUS_AGES];	/* the curve of the whole group */

		for (int i = JANUS_AGES - 1; i >= 0; i--)
		{
			double		back = 0,
						lost = 0;

			for (int kind = 0; kind < JANUS_KINDS; kind++)
			{
				JanusAges  *a = janus_curve(slot, kind * JANUS_USE_CLASSES + class);
				float		b = janus_float(pg_atomic_read_u32(&a->back[i]));
				float		l = janus_float(pg_atomic_read_u32(&a->lost[i]));

				back += b;
				lost += l;
				pages[kind] += b + l;
			}
			got_here += back + lost;
			expected[i] = (back + JANUS_PRIOR_PAGES * JANUS_PRIOR_SHARE) /
				(got_here - lost / 2 + JANUS_PRIOR_PAGES);
		}
		janus_learn_ages(none, none, expected, table);
		for (int kind = 0; kind < JANUS_KINDS; kind++)
		{
			JanusAges  *a = janus_curve(slot, kind * JANUS_USE_CLASSES + class);
			float		back[JANUS_AGES],
						lost[JANUS_AGES];
			int32		score[JANUS_AGES];
			const int32 *from = table;

			if (pages[kind] >= JANUS_LEARN_PAGES)
			{
				for (int i = 0; i < JANUS_AGES; i++)
				{
					back[i] = janus_count_take(&a->back[i]);
					lost[i] = janus_count_take(&a->lost[i]);
				}
				janus_learn_ages(back, lost, expected, score);
				from = score;
			}
			for (int i = 0; i < JANUS_AGES; i++)
				pg_atomic_write_u32(&a->score[i], (uint32) from[i]);
		}
	}
}

/*
 * After a load of P, outside the calendar lock: a new group of tables at once,
 * then one group at a time.  Who does not get learn_lock goes on.
 */
static void
janus_learn(int slot)
{
	uint64		loads;
	int			next;

	if (pg_atomic_read_u32(&janus->seen[slot]) == 0 &&
		LWLockConditionalAcquire(&pbm->learn_lock, LW_EXCLUSIVE))
	{
		if (pg_atomic_read_u32(&janus->seen[slot]) == 0)
		{
			pg_atomic_write_u32(&janus->seen[slot], 1);
			janus_learn_table(slot);
		}
		LWLockRelease(&pbm->learn_lock);
	}

	loads = pg_atomic_read_u64(&janus->loads);
	if (loads < pg_atomic_read_u64(&janus->learn_at) ||
		!LWLockConditionalAcquire(&pbm->learn_lock, LW_EXCLUSIVE))
		return;
	if (loads >= pg_atomic_read_u64(&janus->learn_at))
	{
		pg_atomic_write_u64(&janus->learn_at, loads +
							NBuffers / (JANUS_LEARN_DIV * JANUS_TABLES));
		next = janus->learn_next;
		janus->learn_next = (next + 1) % JANUS_TABLES;
		if (pg_atomic_read_u32(&janus->news[next]) >=
			(uint32) Min(NBuffers / JANUS_NEWS_DIV, JANUS_LEARN_NEWS))
		{
			pg_atomic_write_u32(&janus->news[next], 0);
			janus_learn_table(next);
		}
	}
	LWLockRelease(&pbm->learn_lock);
}

/* the score of a page of P at 'loads' loads of P: the highest one goes first */
static inline int64
janus_score(int buf_id, uint64 word, uint64 loads)
{
	int64		age = (int64) (loads + 1 - JANUS_WORD_NUMBER(word));
	JanusAges  *a;

	/* not pinned: a torn tag only gives the curve of another group */
	a = janus_curve(janus_table_slot(GetBufferDescriptor(buf_id)->tag.relNumber),
					janus_class(word, janus_is_dirty(buf_id)));
	return (int32) pg_atomic_read_u32(&a->score[janus_age(age > 0 ? (uint64) age : 0)]);
}

/*-------------------------------------------------------------------------
 * The calendar (calendar_lock held, but by pbm_janus_forget() at its start)
 *-------------------------------------------------------------------------
 */

static inline int32
janus_day_of(int buf_id)
{
	return (int32) pg_atomic_read_u32(&janus_link[buf_id].day);
}

static void
janus_calendar_unlink(int buf_id)
{
	int32		day = janus_day_of(buf_id);
	int32		next = janus_link[buf_id].next;
	int32		prev = janus_link[buf_id].prev;

	if (day < 0)
		return;
	if (prev >= 0)
		janus_link[prev].next = next;
	else
		janus->first[day] = next;
	if (next >= 0)
		janus_link[next].prev = prev;
	else
		janus->last[day] = prev;
	janus->count[day]--;
	if (((uint64) day - janus->oldest) % JANUS_DAYS <= janus->today - janus->oldest)
		janus->due--;
	pg_atomic_write_u32(&janus_link[buf_id].day, (uint32) -1);
}

/* write the page at the end of the day of this load, or of the nearest day there is */
static void
janus_calendar_put(int buf_id, uint64 load)
{
	uint64		day = load / janus->day_loads;
	int32		place;

	Assert(janus_day_of(buf_id) < 0);
	if (day < janus->oldest)
		day = janus->oldest;
	if (day >= janus->today + JANUS_DAYS_AHEAD)
		day = janus->today + JANUS_DAYS_AHEAD - 1;
	if (day <= janus->today)
		janus->due++;
	place = (int32) (day % JANUS_DAYS);
	janus_link[buf_id].next = -1;
	janus_link[buf_id].prev = janus->last[place];
	if (janus->last[place] >= 0)
		janus_link[janus->last[place]].next = buf_id;
	else
		janus->first[place] = buf_id;
	janus->last[place] = buf_id;
	janus->count[place]++;
	pg_atomic_write_u32(&janus_link[buf_id].day, (uint32) place);
}

/* the days that have come since the last time */
static void
janus_calendar_advance(void)
{
	while (janus->today < pg_atomic_read_u64(&janus->loads) / janus->day_loads)
	{
		janus->today++;
		janus->due += janus->count[janus->today % JANUS_DAYS];
		if (janus->today - janus->oldest < JANUS_DAYS_AHEAD)
			continue;
		/* no room for another day: its pages, all of them in use, go to today */
		for (int32 id; (id = janus->first[janus->oldest % JANUS_DAYS]) >= 0;)
		{
			janus_calendar_unlink(id);
			janus_calendar_put(id, pg_atomic_read_u64(&janus->loads));
		}
		janus->oldest++;
	}
	while (janus->oldest < janus->today &&
		   janus->count[janus->oldest % JANUS_DAYS] == 0)
		janus->oldest++;
}

/* the load at which the page gets to the level, if it is not used before */
static uint64
janus_leaves_at(int buf_id)
{
	const uint64 now = pg_atomic_read_u64(&janus->loads);
	const uint64 word = pg_atomic_read_u64(&janus_word[buf_id]);
	const uint64 number = JANUS_WORD_NUMBER(word);
	JanusAges  *a;
	int			age;

	a = janus_curve(janus_table_slot(GetBufferDescriptor(buf_id)->tag.relNumber),
					janus_class(word, janus_is_dirty(buf_id)));
	age = janus_age(now + 1 > number ? now + 1 - number : 0);
	if ((int32) pg_atomic_read_u32(&a->score[age]) >=
		janus->level)
		return now;
	while (++age < JANUS_AGES)
		if ((int32) pg_atomic_read_u32(&a->score[age]) >=
			janus->level)
			return number + janus->age_start[age];
	return PG_UINT64_MAX;
}

static void
janus_calendar_add(int buf_id)
{
	janus_calendar_advance();
	janus_calendar_unlink(buf_id);
	janus_calendar_put(buf_id, janus_leaves_at(buf_id));
}

/* give their day to the pages that hits demoted from S */
static void
janus_calendar_drain(void)
{
	while (pg_atomic_read_u32(&janus->ndemoted) > 0)
	{
		int32		id;

		SpinLockAcquire(&janus->demoted_lock);
		id = janus_demoted_ids[janus->demoted_head];
		janus->demoted_head = (janus->demoted_head + 1) % NBuffers;
		janus_demoted_queued[id] = 0;
		pg_atomic_fetch_sub_u32(&janus->ndemoted, 1);
		SpinLockRelease(&janus->demoted_lock);

		/* it may have left the pool, or left P again, since */
		if (!pbm_janus_is_s(id) && pg_atomic_read_u64(&janus_word[id]) != 0)
			janus_calendar_add(id);
	}
}

/* a hit demoted this buffer: without the calendar lock */
static void
janus_demoted_push(int buf_id)
{
	JANUS_COUNT(JD_DEMOTED);
	SpinLockAcquire(&janus->demoted_lock);
	if (!janus_demoted_queued[buf_id])
	{
		uint32		n = pg_atomic_read_u32(&janus->ndemoted);

		janus_demoted_ids[(janus->demoted_head + n) % NBuffers] = buf_id;
		janus_demoted_queued[buf_id] = 1;
		pg_atomic_fetch_add_u32(&janus->ndemoted, 1);
	}
	SpinLockRelease(&janus->demoted_lock);
}

/*
 * The page that was in this buffer left the pool (the buffer header lock is no
 * longer held): take the buffer off the calendar, unless it has a new page of P
 * already.  Only the one who loads a page gives a buffer a day, so a buffer
 * seen on no day needs no lock.
 */
void
pbm_janus_forget(BufferDesc *buf)
{
	int			id = buf->buf_id;

	if (janus_day_of(id) < 0)
		return;
	JANUS_COUNT(JD_FORGET);
	LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
	janus_calendar_drain();
	if (pg_atomic_read_u64(&janus_word[id]) == 0)
		janus_calendar_unlink(id);
	LWLockRelease(&pbm->calendar_lock);
}

/*-------------------------------------------------------------------------
 * Hooks
 *-------------------------------------------------------------------------
 */

/*
 * A page is about to be read into the pool (no lock held): choose its region,
 * consult its ghosts and say whether it uses the private ring of its strategy.
 * The choice is made once, here, so that the buffer and the region agree.
 */
void
pbm_janus_before_load(PbmLoad *load, const BufferTag *tag, uint32 hashcode,
					  int io_context)
{
	load->group = pbm_bg_get_or_create(tag);
	load->to_scan = false;
	load->p_return = false;
	load->p_uses = 0;

	/* VACUUM and bulk writes always keep their ring */
	load->private_ring = (io_context == IOCONTEXT_VACUUM ||
						  io_context == IOCONTEXT_BULKWRITE);
	if (load->private_ring)
		return;

	/* a bulk read asks for another scan near, the others for any scan */
	if (load->group != NULL)
		load->to_scan = (io_context == IOCONTEXT_BULKREAD) ?
			pbm_bg_shared_soon(load->group) :
			pg_atomic_read_u32(&load->group->nscans) > 0;

	/* a bulk read keeps its ring unless another scan needs the page soon */
	load->private_ring = (io_context == IOCONTEXT_BULKREAD && !load->to_scan);

	load->p_return = janus_on_miss(tag, hashcode, load->private_ring,
								   &load->p_uses);
}

/*
 * A page was just loaded (pinned).  'load' is what pbm_janus_before_load() said
 * of it, or NULL for a new block of the relation (extension).  A page of a
 * private strategy ring stays out of S and of the calendar (word 0).  Any other
 * page of P, a new block too, gets the next load number and a day; one that
 * comes back soon after its eviction from P is already reused.
 */
void
pbm_janus_on_load(BufferDesc *buf, const PbmLoad *load)
{
	pg_atomic_uint64 *word = &janus_word[buf->buf_id];

	Assert(!pbm_janus_is_s(buf->buf_id));
	pg_atomic_write_u32(&janus_debug_ring[buf->buf_id],
						load != NULL && load->private_ring);

	if (load != NULL && load->private_ring)
		pg_atomic_write_u64(word, 0);
	else if (load != NULL && load->to_scan)
	{
		pg_atomic_write_u64(word, 0);
		pbm_janus_set_s(buf->buf_id, true);
		pg_atomic_fetch_add_u32(&pbm->janus_s_count, 1);
	}
	else
	{
		uint64		n = pg_atomic_fetch_add_u64(&janus->loads, 1) + 1;
		uint64		zone;

		janus_learn(janus_table_slot(buf->tag.relNumber));
		zone = janus_zone(&buf->tag);
		pg_atomic_write_u64(word, zone | (load != NULL && load->p_return ?
										  JANUS_WORD_REUSED(n, load->p_uses) :
										  JANUS_WORD_ONCE(n)));
		janus_map_set(&buf->tag, true);
		pg_atomic_write_u32(&janus_first_ids[(n - 1) % NBuffers],
							(uint32) buf->buf_id + 1);

		LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
		janus_calendar_drain();
		janus_calendar_add(buf->buf_id);
		LWLockRelease(&pbm->calendar_lock);
	}
}

/*
 * A hit on a page of P (pinned).  A page seen once with fewer than a burst of
 * loads after it is still in its first visit, and nothing changes; an old value
 * of the count just looks like that.  Otherwise the page is reused as of now,
 * with one more use unless its last access was less than a burst ago (the first
 * use always counts).  The pin keeps the page in the buffer, so a plain write
 * is enough: concurrent hits can only lose a use.  It is skipped when the word
 * would not change, to leave its cache line shared.
 */
static void
janus_point_hit(BufferDesc *buf)
{
	uint64		word = pg_atomic_read_u64(&janus_word[buf->buf_id]);
	uint64		count = pg_atomic_read_u64(&janus->loads);
	const uint64 burst = Max(JANUS_BURST, NBuffers / JANUS_BURST_DIV);
	int			uses;
	uint64		reused;

	if (word != 0 && count + 1 >= JANUS_WORD_NUMBER(word) + burst)
		janus_came_back(janus_table_slot(buf->tag.relNumber),
						janus_class(word, janus_is_dirty(buf->buf_id)),
						count + 1 - JANUS_WORD_NUMBER(word));
	if (word == 0)
	{
		/* a private ring brought it */
		uses = 0;
		janus_map_set(&buf->tag, true);
	}
	else if (!JANUS_IS_REUSED(word))
	{
		if (count < JANUS_WORD_NUMBER(word) + burst)
			return;
		uses = 1;
	}
	else
	{
		uses = JANUS_WORD_USES(word);
		if (uses > 0 && count + 1 < JANUS_WORD_NUMBER(word) + burst)
			return;
		if (uses == 0 ||
			(uses < JANUS_MAX_USES &&
			 count + 1 >= JANUS_WORD_NUMBER(word) + burst))
			uses++;
	}

	reused = janus_zone(&buf->tag) | JANUS_WORD_REUSED(count + 1, uses);
	if (word != reused)
		pg_atomic_write_u64(&janus_word[buf->buf_id], reused);
}

/*
 * A page was found in the pool (pin held).  Demotion: a hit on a page of S
 * whose block group no scan wants any more (an index scan reading it, for
 * instance) moves it to P, as a reused page.
 */
void
pbm_janus_on_hit(BufferDesc *buf)
{
	PbmBufferMeta *meta;
	PbmBlockGroup *group;
	uint64		zone;
	bool		demoted = false;

	if (!pbm_janus_is_s(buf->buf_id))
	{
		janus_point_hit(buf);
		return;
	}

	meta = pbm_buffer_meta(buf);
	group = meta->bg;			/* stable: the caller holds a pin */
	if (group == NULL || group == &pbm->overflow_group ||
		pg_atomic_read_u32(&group->nscans) != 0)
		return;

	zone = janus_zone(&buf->tag);
	SpinLockAcquire(&meta->slock);
	if (pbm_janus_is_s(buf->buf_id))
	{
		/* the word first: whoever sees the page in P sees it reused */
		pg_atomic_write_u64(&janus_word[buf->buf_id], zone |
							JANUS_WORD_REUSED(pg_atomic_read_u64(&janus->loads) + 1, 0));
		pg_write_barrier();
		pbm_janus_set_s(buf->buf_id, false);
		demoted = true;
	}
	SpinLockRelease(&meta->slock);

	if (demoted)
	{
		janus_map_set(&buf->tag, true);
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
		janus_demoted_push(buf->buf_id);
	}
}

/*
 * The page leaves the pool (buffer header lock held, so no calendar lock: the
 * caller calls pbm_janus_forget() afterwards)
 */
void
pbm_janus_on_remove(BufferDesc *buf)
{
	if (pg_atomic_read_u64(&janus_word[buf->buf_id]) != 0)
		janus_map_set(&buf->tag, false);
	pg_atomic_write_u64(&janus_word[buf->buf_id], 0);

	if (pbm_janus_is_s(buf->buf_id))
	{
		pbm_janus_set_s(buf->buf_id, false);
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
	}
}

static inline uint64
janus_ghost_fingerprint(const BufferTag *tag)
{
	uint32		fp = (uint32) hash_bytes_extended((const unsigned char *) tag,
												  sizeof(BufferTag),
												  JANUS_GHOST_SEED);

	return ((uint64) (fp & 0xFFFFFFF0) << 32) | JANUS_GHOST_SET;
}

/*
 * The page is being evicted by the replacement policy (header lock held).  The
 * word is read here, before pbm_on_evict() clears it: see
 * InvalidateVictimBuffer().  'was_dirty': whether the victim had to be written.
 * A page of P is remembered beside its ghost; one remembered there before, and
 * not asked for since, is forgotten: it teaches that it was not used.
 */
void
pbm_janus_on_victim(BufferDesc *buf, uint32 hashcode, bool was_dirty)
{
	int			region = pbm_janus_is_s(buf->buf_id) ? 1 : 0;
	uint32		stamp;

	if (region == 0)
	{
		uint64		word = pg_atomic_read_u64(&janus_word[buf->buf_id]);
		uint64		life = 0;
		uint64		old;

		if (word != 0)
			life = JANUS_LIFE_KNOWN |
				JANUS_LIFE(JANUS_WORD_NUMBER(word),
						   janus_table_slot(buf->tag.relNumber),
						   janus_class(word, was_dirty),
						   JANUS_WORD_USES(word));
		old = pg_atomic_exchange_u64(&janus_lives[hashcode % NBuffers], life);
		if (old & JANUS_LIFE_KNOWN)
		{
			int			slot = JANUS_LIFE_SLOT(old);
			uint32		loads = (uint32) pg_atomic_read_u64(&janus->loads) -
				JANUS_LIFE_NUMBER(old);

			janus_count_one(&janus_curve(slot, JANUS_LIFE_CLASS(old))->lost[janus_age(loads)]);
			pg_atomic_fetch_add_u32(&janus->news[slot], 1);
		}
	}

	stamp = (uint32) pg_atomic_fetch_add_u64(&pbm->janus_evict_count[region], 1);
	pg_atomic_write_u64(&janus_ghost[(int64) region * NBuffers +
									 hashcode % NBuffers],
						janus_ghost_fingerprint(&buf->tag) | stamp);
}

/* Move the target of S by 'delta' sixteenths of a buffer, within 1% and 99% */
static void
janus_adjust_target(int64 delta)
{
	int64		low = (int64) NBuffers * 16 / 100;
	int64		high = (int64) NBuffers * 16 * 99 / 100;
	uint64		old = pg_atomic_read_u64(&pbm->janus_target_x16);
	uint64		new;

	do
	{
		new = (uint64) Max(low, Min(high, (int64) old + delta));
	} while (new != old &&
			 !pg_atomic_compare_exchange_u64(&pbm->janus_target_x16, &old, new));
}

/*
 * A page is about to be read: was it evicted from a region not long ago?
 * Returns true when this backend consumed a recent ghost of P (a ghost of S
 * neither grants nor cancels it).  S grows only for a page that would have fit
 * in the pool with the present pages of S.  A page read into the ring of a bulk
 * read does not enter P, so its ghost of P stays; its ghost of S counts: it is
 * how the last of the scans that share a page says that S was too small.  A
 * page that comes back to P teaches at which age, and *p_uses is what it keeps
 * of its uses.
 */
static bool
janus_on_miss(const BufferTag *tag, uint32 hashcode, bool ring, int *p_uses)
{
	uint64		fp = janus_ghost_fingerprint(tag);
	bool		p_return = false;

	for (int region = ring ? 1 : 0; region < 2; region++)
	{
		pg_atomic_uint64 *slot = &janus_ghost[(int64) region * NBuffers +
											  hashcode % NBuffers];
		uint64		entry = pg_atomic_read_u64(slot);
		uint32		age;

		if ((entry & JANUS_GHOST_TAG_MASK) != fp)
			continue;
		if (region == 0)
		{
			pg_atomic_uint64 *lives = &janus_lives[hashcode % NBuffers];
			uint64		life = pg_atomic_read_u64(lives);

			/* only the one who takes it counts it */
			if ((life & JANUS_LIFE_KNOWN) != 0 &&
				pg_atomic_compare_exchange_u64(lives, &life,
											   life & ~JANUS_LIFE_KNOWN))
			{
				uint32		loads = (uint32) pg_atomic_read_u64(&janus->loads) +
					1 - JANUS_LIFE_NUMBER(life);

				janus_came_back(JANUS_LIFE_SLOT(life), JANUS_LIFE_CLASS(life),
								loads);
				*p_uses = JANUS_LIFE_USES(life) / 2 + 1;
			}
		}
		age = (uint32) pg_atomic_read_u64(&pbm->janus_evict_count[region]) -
			(uint32) entry;
		/* only the one who empties the entry counts the hit */
		if (age > (uint32) NBuffers ||
			!pg_atomic_compare_exchange_u64(slot, &entry, 0))
			continue;

		if (region == 0)
		{
			p_return = true;
			janus_adjust_target(-16);
		}
		else if ((uint64) pg_atomic_read_u32(&pbm->janus_s_count) + age <=
				 (uint64) NBuffers)
			janus_adjust_target((int64) rint(16 * PBM_JANUS_SCAN_WEIGHT));
	}
	return p_return;
}

/*-------------------------------------------------------------------------
 * Victims
 *-------------------------------------------------------------------------
 */

/*
 * Pin the buffer if it holds a valid page and nobody holds it, in one atomic
 * step (not tracked: the caller of pbm_get_victim() does it).
 */
static bool
janus_pin(BufferDesc *buf, uint64 *buf_state)
{
	uint64		old_state = pg_atomic_read_u64(&buf->state);

	for (;;)
	{
		uint64		state = old_state;

		if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
			(state & (BM_TAG_VALID | BM_VALID)) != (BM_TAG_VALID | BM_VALID))
			return false;
		if (unlikely(state & BM_LOCKED))
		{
			old_state = WaitBufHdrUnlocked(buf);
			continue;
		}
		state += BUF_REFCOUNT_ONE;
		if (pg_atomic_compare_exchange_u64(&buf->state, &old_state, state))
		{
			*buf_state = state;
			return true;
		}
	}
}

/*
 * A page on no day, met by the checks: with usage_count 0 it goes (pinned),
 * otherwise it gets one less, as under the clock hand.
 */
static bool
janus_take_dayless(BufferDesc *buf, uint64 *buf_state)
{
	uint64		old_state = pg_atomic_read_u64(&buf->state);

	for (;;)
	{
		uint64		state = old_state;

		if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
			(state & (BM_TAG_VALID | BM_VALID)) != (BM_TAG_VALID | BM_VALID))
			return false;
		if (unlikely(state & BM_LOCKED))
		{
			old_state = WaitBufHdrUnlocked(buf);
			continue;
		}
		if (BUF_STATE_GET_USAGECOUNT(state) == 0)
		{
			state += BUF_REFCOUNT_ONE;
			if (pg_atomic_compare_exchange_u64(&buf->state, &old_state, state))
			{
				*buf_state = state;
				return true;
			}
		}
		else
		{
			state -= BUF_USAGECOUNT_ONE;
			if (pg_atomic_compare_exchange_u64(&buf->state, &old_state, state))
				return false;
		}
	}
}

/*
 * The pages that entered P a given number of loads ago, at five ages, and were
 * not used since.  A page that just became a bad one is found at once.  The
 * best of them, -1: none.  Only hints: no lock.
 */
static int
janus_queues(uint64 total)
{
	static const int parts[] = {256, 64, 16, 4, 1};
	int			best = -1;
	int64		best_score = 0;

	for (int i = 0; i < lengthof(parts); i++)
	{
		uint32		k = NBuffers / parts[i];
		uint32		id;
		uint64		state;
		uint64		word;
		int64		score;

		if (k == 0 || total < k)
			continue;
		id = pg_atomic_read_u32(&janus_first_ids[(total - k) % NBuffers]);
		if (id == 0 || id > (uint32) NBuffers)
			continue;
		id--;
		state = pg_atomic_read_u64(&GetBufferDescriptor(id)->state);
		word = pg_atomic_read_u64(&janus_word[id]);
		if (BUF_STATE_GET_REFCOUNT(state) != 0 || !(state & BM_VALID) ||
			pbm_janus_is_s(id) || JANUS_WORD_NUMBER(word) != total - k + 1)
			continue;
		score = janus_score(id, word, total);
		if (best < 0 || score > best_score)
		{
			best = id;
			best_score = score;
		}
	}
	return best;
}

/*
 * A victim of the calendar, pinned, or NULL if every page of P is in use or P
 * is empty (calendar_lock held).  'queued' is what the queues offer, or -1.
 */
static BufferDesc *
janus_calendar_victim(int queued, uint64 *buf_state)
{
	const uint64 now = pg_atomic_read_u64(&janus->loads);
	int64		target;
	int64		step;
	int			best = queued;
	int64		best_score = queued < 0 ? PG_INT64_MIN :
		janus_score(queued, pg_atomic_read_u64(&janus_word[queued]), now);
	int			nearly = 0;

	janus_calendar_drain();
	janus_calendar_advance();

	/* too few pages to choose from: ask less of them; too many: ask more */
	target = (NBuffers - (int64) pg_atomic_read_u32(&pbm->janus_s_count)) / JANUS_DUE_DIV;
	if (target > JANUS_DUE)
		target = JANUS_DUE;
	step = (janus->due - target) * JANUS_LEVEL_STEP;
	janus->level += Max(-JANUS_LEVEL_STEP_MAX, Min(JANUS_LEVEL_STEP_MAX, step));

	/*
	 * The level and the curves change, so some page may be due before its day.
	 * A page of a private ring, on no day, is found here too.
	 */
	for (int i = 0; i < JANUS_CHECKS; i++)
	{
		int			id;

		janus->check = (janus->check + 1) % NBuffers;
		id = janus->check;
		if (janus_day_of(id) >= 0)
		{
			if (pg_atomic_read_u64(&janus_word[id]) == 0)
				janus_calendar_unlink(id);	/* it left the pool */
			else
			{
				uint64		load = janus_leaves_at(id);

				janus_calendar_unlink(id);
				janus_calendar_put(id, load);
			}
		}
		else if (!pbm_janus_is_s(id) &&
				 janus_take_dayless(GetBufferDescriptor(id), buf_state))
			return GetBufferDescriptor(id);
	}

	for (int i = 0; i < JANUS_DUE_MAX && janus->due > 0; i++)
	{
		int			id;
		uint64		word;
		uint64		load;

		while (janus->count[janus->oldest % JANUS_DAYS] == 0)
			janus->oldest++;
		id = janus->first[janus->oldest % JANUS_DAYS];
		word = pg_atomic_read_u64(&janus_word[id]);
		if (word == 0)
		{
			janus_calendar_unlink(id);	/* it left the pool */
			continue;
		}
		load = janus_leaves_at(id);
		if (load <= now &&
			BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&GetBufferDescriptor(id)->state)) == 0)
		{
			int			chosen = best >= 0 &&
				best_score >= janus_score(id, word, now) ? best : id;

			if (janus_pin(GetBufferDescriptor(chosen), buf_state))
				return GetBufferDescriptor(chosen);
			if (chosen == best)
			{
				best = -1;		/* just taken: look at this day again */
				best_score = PG_INT64_MIN;
				continue;
			}
		}
		janus_calendar_unlink(id);
		janus_calendar_put(id, load > now ? load : now + janus->day_loads);
	}

	/* no day has come: the best of the first pages to come */
	for (uint64 day = janus->today + 1;
		 day < janus->today + JANUS_DAYS_AHEAD && nearly < JANUS_EARLY_MAX; day++)
		for (int32 id = janus->first[day % JANUS_DAYS];
			 id >= 0 && nearly < JANUS_EARLY_MAX; id = janus_link[id].next)
		{
			uint64		word = pg_atomic_read_u64(&janus_word[id]);
			int64		score;

			if (word == 0 ||
				BUF_STATE_GET_REFCOUNT(pg_atomic_read_u64(&GetBufferDescriptor(id)->state)) != 0)
				continue;
			nearly++;
			score = janus_score(id, word, now);
			if (score > best_score)
			{
				best = id;
				best_score = score;
			}
		}
	if (best >= 0 && janus_pin(GetBufferDescriptor(best), buf_state))
		return GetBufferDescriptor(best);
	return NULL;
}

/* Victim of the point region, pinned but not tracked, or NULL if there is none */
BufferDesc *
pbm_janus_get_point(uint64 *buf_state)
{
	BufferDesc *buf;
	int			queued;

	queued = janus_queues(pg_atomic_read_u64(&janus->loads));

	LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
	buf = janus_calendar_victim(queued, buf_state);
	LWLockRelease(&pbm->calendar_lock);

	JANUS_COUNT(buf == NULL ? JD_NO_VICTIM : JD_VICTIM);
	if (buf == NULL)
		janus_adjust_target(-16);	/* nothing to give up here: S is too large */
	return buf;
}

/*
 * For the background writer: the dirty pages among the next ones of the
 * calendar.  Fills 'ids' with up to 'max_ids' buffers and returns how many;
 * stops after 'max_victims' pages that could be evicted, clean ones included,
 * whose number goes to *nvictims.  Nothing is changed.
 */
int
pbm_janus_clean_list(int *ids, int max_ids, int max_victims, int *nvictims)
{
	int			n = 0;
	int			victims = 0;
	int			looked = 0;

	LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
	for (uint64 day = janus->oldest;
		 day < janus->today + JANUS_DAYS_AHEAD && looked < JANUS_CLEAN_LOOK &&
		 victims < max_victims && n < max_ids; day++)
		for (int32 id = janus->first[day % JANUS_DAYS];
			 id >= 0 && looked < JANUS_CLEAN_LOOK &&
			 victims < max_victims && n < max_ids; id = janus_link[id].next)
		{
			uint64		state = pg_atomic_read_u64(&GetBufferDescriptor(id)->state);

			looked++;
			if (BUF_STATE_GET_REFCOUNT(state) != 0 || !(state & BM_VALID))
				continue;
			victims++;
			if (state & BM_DIRTY)
				ids[n++] = id;
		}
	LWLockRelease(&pbm->calendar_lock);

	JANUS_COUNT(JD_CLEAN_LIST);
	*nvictims = victims;
	return n;
}

/*
 * Neither region gave a victim: the clock sweep of StrategyGetBuffer() over all
 * the buffers.
 */
BufferDesc *
pbm_janus_get_any(uint64 *buf_state)
{
	int			trycounter = NBuffers;

	JANUS_COUNT(JD_GET_ANY);
	for (;;)
	{
		BufferDesc *buf = GetBufferDescriptor(StrategyClockTick());
		uint64		old_state = pg_atomic_read_u64(&buf->state);

		for (;;)
		{
			uint64		state = old_state;

			if (BUF_STATE_GET_REFCOUNT(state) != 0)
			{
				if (--trycounter == 0)
					elog(ERROR, "no unpinned buffers available");
				break;
			}
			if (unlikely(state & BM_LOCKED))
			{
				old_state = WaitBufHdrUnlocked(buf);
				continue;
			}
			if (BUF_STATE_GET_USAGECOUNT(state) != 0)
			{
				state -= BUF_USAGECOUNT_ONE;
				if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
												   state))
				{
					trycounter = NBuffers;
					break;
				}
			}
			else
			{
				state += BUF_REFCOUNT_ONE;
				if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
												   state))
				{
					*buf_state = state;
					return buf;
				}
			}
		}
	}
}

/* Buffers of the scan region */
uint32
pbm_janus_s_pages(void)
{
	return pg_atomic_read_u32(&pbm->janus_s_count);
}

/* The state of the calendar, for the LOG of a checkpoint */
void
pbm_janus_log_state(void)
{
	int64		due;
	int64		level;
	int64		pages = 0;

	LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
	due = janus->due;
	level = janus->level;
	for (int i = 0; i < JANUS_DAYS; i++)
		pages += janus->count[i];
	LWLockRelease(&pbm->calendar_lock);

	ereport(LOG,
			(errmsg_internal("JANUS: %lld pages on the calendar, %lld due, level %.4f",
							 (long long) pages, (long long) due,
							 (double) level / JANUS_UNIT)));
}

/*
 * debug/janus only: is every page of P on the calendar exactly once, and no
 * other buffer?  Meaningful only with the server quiet: a CHECKPOINT after the
 * clients stopped.
 */
void
pbm_janus_check(void)
{
	uint8	   *seen = palloc0(NBuffers);
	int			on_calendar = 0, twice = 0, broken = 0, empty = 0, in_s = 0,
				no_word = 0, lost = 0, ring = 0, p_pages = 0, s_pages = 0;
	int			s_count_off = 0;	/* not atomic with the S bits */
	int64		due = 0;

	LWLockAcquire(&pbm->calendar_lock, LW_EXCLUSIVE);
	janus_calendar_drain();
	for (int place = 0; place < JANUS_DAYS; place++)
	{
		int32		prev = -1;
		int			n = 0;

		for (int32 id = janus->first[place]; id >= 0 && n <= NBuffers;
			 id = janus_link[id].next)
		{
			if (seen[id]++)
				twice++;
			if (janus_day_of(id) != place || janus_link[id].prev != prev)
				broken++;
			prev = id;
			n++;
		}
		if (n != janus->count[place] || janus->last[place] != prev)
			broken++;
		on_calendar += n;
		if (((uint64) place - janus->oldest) % JANUS_DAYS <=
			janus->today - janus->oldest)
			due += n;
	}
	if (due != janus->due)
		broken++;

	for (int id = 0; id < NBuffers; id++)
	{
		uint64		state = pg_atomic_read_u64(&GetBufferDescriptor(id)->state);
		bool		page = (state & BM_TAG_VALID) != 0;
		bool		s = pbm_janus_is_s(id);

		if (s)
			s_pages++;
		if (page && !s)
			p_pages++;
		if (!seen[id] && janus_day_of(id) >= 0)
			broken++;
		if (seen[id])
		{
			if (!page)
				empty++;
			if (s)
				in_s++;
			if (pg_atomic_read_u64(&janus_word[id]) == 0)
				no_word++;
		}
		else if (page && !s)
		{
			if (pg_atomic_read_u32(&janus_debug_ring[id]))
				ring++;
			else
				lost++;
		}
	}
	if (s_pages != (int) pg_atomic_read_u32(&pbm->janus_s_count))
		s_count_off = 1;
	LWLockRelease(&pbm->calendar_lock);
	pfree(seen);

	ereport(LOG,
			(errmsg_internal("JANUS check: errors=%d twice=%d empty=%d in_s=%d no_word=%d lost=%d broken=%d s_count_off=%d | p=%d s=%d calendar=%d ring_no_day=%d",
							 twice + empty + in_s + no_word + lost + broken + s_count_off,
							 twice, empty, in_s, no_word, lost, broken, s_count_off,
							 p_pages, s_pages, on_calendar, ring)));
	ereport(LOG,
			(errmsg_internal("JANUS counts: victim=%llu no_victim=%llu get_any=%llu forget=%llu demoted=%llu clean_list=%llu",
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_VICTIM]),
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_NO_VICTIM]),
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_GET_ANY]),
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_FORGET]),
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_DEMOTED]),
							 (unsigned long long) pg_atomic_read_u64(&janus_debug_count[JD_CLEAN_LIST]))));
}
