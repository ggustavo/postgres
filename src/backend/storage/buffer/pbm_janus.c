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
 * Rule of the point region: a page is "seen once" or "reused".
 *
 *	1. A new page enters seen once.  Accesses while the next PBM_JANUS_BURST
 *	   pages are admitted belong to the same burst and do not count; the first
 *	   one after that makes the page reused.
 *	2. A page that comes back soon after its eviction from P (a ghost of P, see
 *	   below) enters reused.
 *	3. To free a buffer, the page admitted K = max(1, NBuffers / 64) admissions
 *	   ago is tried first: it goes if it is still seen once, clean, unpinned and
 *	   with a usage_count of at most 1.
 *	4. Otherwise the hand of CLOCK moves.  The first page seen once (or empty
 *	   buffer) with usage_count 0 goes.  If PBM_JANUS_WINDOW reused pages with
 *	   usage_count 0 are found before one, the one with the highest score goes:
 *
 *			log2(age) + weight[table][class of uses]
 *
 *	   The age is the number of admissions since the last access.  A weight of 1
 *	   makes a page look twice as old (it goes earlier), -1 half as old.
 *
 * All the state of a page of P is one 64-bit word, janus_word[buf_id]:
 *
 *	(n << 4)		seen once, admission number n (0 = not in the ring of the
 *					admissions: empty buffer, extension, private strategy ring,
 *					page of S)
 *	(c << 4) | (u << 1) | 1		reused, c = number of admissions, plus one, at
 *					its last access; u = uses, from 0 to 4
 *
 * A use is an access at least PBM_JANUS_BURST admissions after the previous one
 * (any access, if there was none yet).  The classes are 0, 1, 2 to 3, and 4 or
 * more uses.
 *
 * So the clock of the point region is the number of admissions, and a hit takes
 * neither a lock nor the time.  The word is written when the page is loaded and
 * on its hits (pin held) and cleared when the page leaves the pool (buffer
 * header lock held, no other pin).  A ring of K buffer ids holds the last
 * admissions.  It only holds hints: the word, checked under the buffer header
 * lock, says whether the buffer still holds that page, and seen once.
 *
 * Weights: one for each group of tables (a hash of the relation) and class of
 * uses, between -2 and 2, 0 at the start.  They are learned from the pages that
 * come back: the eviction of a reused page raises the weight of its class by a
 * small step times the mean rate of early returns, and a reused page that comes
 * back within NBuffers / PBM_JANUS_EARLY_DIV evictions from P lowers it by one
 * step.  In balance every class loses the same share of its pages too early.
 * Nothing of this runs on a hit.
 *
 * Target of S: the policy leaves a ghost of every page it evicts (one entry per
 * hash slot and region: a fingerprint of the tag, how the page left P and the
 * eviction count of the region).  A miss on a ghost no older than NBuffers
 * evictions of its region says that region was too small: the target moves
 * towards it.  A ghost of S counts only if the page would have fit: the pages of
 * S plus the evictions since it left are at most NBuffers.
 *
 * Background writer: it cleans the pages that the hand of rule 4 would evict
 * next, found by rehearsing that rule without changing anything
 * (pbm_janus_next_victim(), used by BgBufferSync()), and the pages of S with
 * usage_count 0 that it meets on the way.  Cleaning every page with usage_count
 * 0, as for CLOCK, would mostly write reused pages that stay in the pool and
 * are dirtied again: the hand takes one in PBM_JANUS_WINDOW of them.
 *
 * src/backend/storage/buffer/pbm_janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "pgstat.h"
#include "port/pg_bitutils.h"
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"

#include <math.h>

pg_atomic_uint32 *janus_is_s = NULL;

/*
 * Ghosts: NBuffers entries for each region.  From the highest bit: fingerprint
 * (28 bits), a bit always set (an entry is never 0, the empty one), whether the
 * page left P reused, its class of uses (2 bits), and the stamp (32 bits).
 */
static pg_atomic_uint64 *janus_ghost = NULL;

#define JANUS_GHOST_SET			(UINT64CONST(1) << 35)
#define JANUS_GHOST_REUSED		(UINT64CONST(1) << 34)
#define JANUS_GHOST_CLASS_SHIFT	32
#define JANUS_GHOST_TAG_MASK	(UINT64CONST(0xFFFFFFF8) << 32)

#define JANUS_GHOST_SEED	UINT64CONST(0x4A414E5553)

/*
 * Admissions to P: their count (the n-th one is admission number n) and the
 * ring of the buffer ids (buf_id + 1, 0 = none) of the last K, the n-th one at
 * (n - 1) % K.  The count is read on every hit of P, so it does not share its
 * cache line with the ring.
 */
typedef struct JanusFirst
{
	pg_atomic_uint64 count;
	char		pad[PG_CACHE_LINE_SIZE - sizeof(pg_atomic_uint64)];
	pg_atomic_uint32 ids[FLEXIBLE_ARRAY_MEMBER];
} JanusFirst;

static JanusFirst *janus_first = NULL;

/* State of the page of each buffer in P (see the top of the file) */
static pg_atomic_uint64 *janus_word = NULL;

#define JANUS_FIRST_K	((uint32) Max(1, NBuffers / 64))

#define JANUS_MAX_USES			4
#define JANUS_WORD_ONCE(n)		((uint64) (n) << 4)
#define JANUS_WORD_REUSED(c, u)	(((uint64) (c) << 4) | ((uint64) (u) << 1) | 1)
#define JANUS_IS_REUSED(word)	(((word) & 1) != 0)
#define JANUS_WORD_NUMBER(word) ((word) >> 4)
#define JANUS_WORD_USES(word)	((int) (((word) >> 1) & 7))

/*
 * Weights of the reused pages (int32) and mean rate of early returns by
 * eviction, both in units of 2^-20
 */
#define JANUS_CLASSES			4
#define JANUS_UNIT_SHIFT		20
#define JANUS_UNIT				(1 << JANUS_UNIT_SHIFT)

typedef struct JanusWeights
{
	pg_atomic_uint32 rate;
	char		pad[PG_CACHE_LINE_SIZE - sizeof(pg_atomic_uint32)];
	pg_atomic_uint32 weight[PBM_JANUS_WEIGHT_SLOTS][JANUS_CLASSES];
} JanusWeights;

static JanusWeights *janus_weights = NULL;

static bool janus_on_miss(const BufferTag *tag, uint32 hashcode, bool ring);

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
	ShmemRequestStruct(.name = "PBM JANUS First Visits",
					   .size = add_size(offsetof(JanusFirst, ids),
										mul_size(sizeof(pg_atomic_uint32), JANUS_FIRST_K)),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_first);
	ShmemRequestStruct(.name = "PBM JANUS Page Words",
					   .size = mul_size(sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_word);
	ShmemRequestStruct(.name = "PBM JANUS Weights",
					   .size = sizeof(JanusWeights),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_weights);
}

void
pbm_janus_shmem_init(void)
{
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_is_s[i], 0);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);
	pg_atomic_init_u64(&janus_first->count, 0);
	for (uint32 i = 0; i < JANUS_FIRST_K; i++)
		pg_atomic_init_u32(&janus_first->ids[i], 0);
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u64(&janus_word[i], 0);
	pg_atomic_init_u32(&janus_weights->rate, JANUS_UNIT / 10);
	for (int i = 0; i < PBM_JANUS_WEIGHT_SLOTS; i++)
		for (int c = 0; c < JANUS_CLASSES; c++)
			pg_atomic_init_u32(&janus_weights->weight[i][c], 0);
	pg_atomic_write_u64(&pbm->janus_target_x16,
						(uint64) NBuffers * 16 * PBM_JANUS_TARGET_PCT / 100);
}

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

	load->p_return = janus_on_miss(tag, hashcode, load->private_ring);
}

/*
 * A page was just loaded (pinned).  'load' is what pbm_janus_before_load() said
 * of it, or NULL for a new block of the relation (extension).  A new block or a
 * page of a private strategy ring stays out of S and of the ring of admissions
 * (number 0).  Any other page of P gets the next admission number; one that
 * comes back soon after its eviction from P is already reused.
 */
void
pbm_janus_on_load(BufferDesc *buf, const PbmLoad *load)
{
	pg_atomic_uint64 *word = &janus_word[buf->buf_id];

	Assert(!pbm_janus_is_s(buf->buf_id));

	if (load == NULL || load->private_ring)
		pg_atomic_write_u64(word, 0);
	else if (load->to_scan)
	{
		pg_atomic_write_u64(word, 0);
		pbm_janus_set_s(buf->buf_id, true);
		pg_atomic_fetch_add_u32(&pbm->janus_s_count, 1);
	}
	else
	{
		uint64		n = pg_atomic_fetch_add_u64(&janus_first->count, 1) + 1;

		pg_atomic_write_u64(word, load->p_return ?
							JANUS_WORD_REUSED(n, 0) : JANUS_WORD_ONCE(n));
		pg_atomic_write_u32(&janus_first->ids[(n - 1) % JANUS_FIRST_K],
							(uint32) buf->buf_id + 1);
	}
}

/*
 * A hit on a page of P (pinned).  A page seen once with fewer than
 * PBM_JANUS_BURST admissions after it is still in its first burst, and nothing
 * changes; an old value of the count just looks like that.  Otherwise the page
 * is reused as of now, with one more use unless its last access was less than
 * PBM_JANUS_BURST admissions ago (the first use always counts).  The pin keeps
 * the page in the buffer, so a plain write is enough: concurrent hits can only
 * lose a use.  It is skipped when the word would not change, to leave its cache
 * line shared.
 */
static void
janus_point_hit(int buf_id)
{
	uint64		word = pg_atomic_read_u64(&janus_word[buf_id]);
	uint64		count = pg_atomic_read_u64(&janus_first->count);
	int			uses;
	uint64		reused;

	if (word == 0)
		uses = 0;
	else if (!JANUS_IS_REUSED(word))
	{
		if (count < JANUS_WORD_NUMBER(word) + PBM_JANUS_BURST)
			return;
		uses = 1;
	}
	else
	{
		uses = JANUS_WORD_USES(word);
		if (uses == 0 ||
			(uses < JANUS_MAX_USES &&
			 count + 1 >= JANUS_WORD_NUMBER(word) + PBM_JANUS_BURST))
			uses++;
	}

	reused = JANUS_WORD_REUSED(count + 1, uses);
	if (word != reused)
		pg_atomic_write_u64(&janus_word[buf_id], reused);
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
	bool		demoted = false;

	if (!pbm_janus_is_s(buf->buf_id))
	{
		janus_point_hit(buf->buf_id);
		return;
	}

	meta = pbm_buffer_meta(buf);
	group = meta->bg;			/* stable: the caller holds a pin */
	if (group == NULL || group == &pbm->overflow_group ||
		pg_atomic_read_u32(&group->nscans) != 0)
		return;

	SpinLockAcquire(&meta->slock);
	if (pbm_janus_is_s(buf->buf_id))
	{
		/* the word first: whoever sees the page in P sees it reused */
		pg_atomic_write_u64(&janus_word[buf->buf_id],
							JANUS_WORD_REUSED(pg_atomic_read_u64(&janus_first->count) + 1, 0));
		pg_write_barrier();
		pbm_janus_set_s(buf->buf_id, false);
		demoted = true;
	}
	SpinLockRelease(&meta->slock);

	if (demoted)
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
}

/* The page leaves the pool (buffer header lock held) */
void
pbm_janus_on_remove(BufferDesc *buf)
{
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

/* Class of uses of a reused page: 0, 1, 2 to 3, 4 or more */
static inline int
janus_class(uint64 word)
{
	int			uses = JANUS_WORD_USES(word);

	return uses < 2 ? uses : uses < 4 ? 2 : 3;
}

static inline pg_atomic_uint32 *
janus_weight(RelFileNumber relNumber, int class)
{
	return &janus_weights->weight[murmurhash32(relNumber) %
								  PBM_JANUS_WEIGHT_SLOTS][class];
}

/* Move a weight by 'delta' units, within its limits */
static void
janus_adjust_weight(pg_atomic_uint32 *weight, int32 delta)
{
	const int32 limit = PBM_JANUS_WEIGHT_LIMIT * JANUS_UNIT;
	uint32		old = pg_atomic_read_u32(weight);
	uint32		new;

	do
	{
		new = (uint32) Max(-limit, Min(limit, (int32) old + delta));
	} while (new != old &&
			 !pg_atomic_compare_exchange_u32(weight, &old, new));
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

/*
 * Score of a reused page of P when 'count' pages were admitted: the highest one
 * goes first.  The word can be newer than the count: the age is at least 1.
 */
static inline int64
janus_score(uint64 word, RelFileNumber relNumber, uint64 count)
{
	int64		age = (int64) (count + 1 - JANUS_WORD_NUMBER(word));

	return janus_log2((uint64) Max(age, 1)) +
		(int32) pg_atomic_read_u32(janus_weight(relNumber, janus_class(word)));
}

/*
 * The page is being evicted by the replacement policy (header lock held).  The
 * word is read here, before pbm_on_evict() clears it: see
 * InvalidateVictimBuffer().
 */
void
pbm_janus_on_victim(BufferDesc *buf, uint32 hashcode)
{
	int			region = pbm_janus_is_s(buf->buf_id) ? 1 : 0;
	uint64		word = pg_atomic_read_u64(&janus_word[buf->buf_id]);
	uint64		left = 0;
	uint32		stamp;

	if (region == 0 && JANUS_IS_REUSED(word))
	{
		int			class = janus_class(word);
		uint32		rate = pg_atomic_read_u32(&janus_weights->rate);

		left = JANUS_GHOST_REUSED | (uint64) class << JANUS_GHOST_CLASS_SHIFT;
		janus_adjust_weight(janus_weight(buf->tag.relNumber, class),
							(int32) (rate >> PBM_JANUS_WEIGHT_STEP_SHIFT));
		pg_atomic_fetch_sub_u32(&janus_weights->rate,
								rate >> PBM_JANUS_RATE_SHIFT);
	}

	stamp = (uint32) pg_atomic_fetch_add_u64(&pbm->janus_evict_count[region], 1);
	pg_atomic_write_u64(&janus_ghost[(int64) region * NBuffers +
									 hashcode % NBuffers],
						janus_ghost_fingerprint(&buf->tag) | left | stamp);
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
 * how the last of the scans that share a page says that S was too small.  A page
 * that left P reused and comes back early lowers the weight of its class.
 */
static bool
janus_on_miss(const BufferTag *tag, uint32 hashcode, bool ring)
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
			if ((entry & JANUS_GHOST_REUSED) != 0 &&
				age <= (uint32) (NBuffers / PBM_JANUS_EARLY_DIV))
			{
				int			class = (entry >> JANUS_GHOST_CLASS_SHIFT) & 3;

				janus_adjust_weight(janus_weight(tag->relNumber, class),
									-(JANUS_UNIT >> PBM_JANUS_WEIGHT_STEP_SHIFT));
				pg_atomic_fetch_add_u32(&janus_weights->rate,
										JANUS_UNIT >> PBM_JANUS_RATE_SHIFT);
			}
		}
		else if ((uint64) pg_atomic_read_u32(&pbm->janus_s_count) + age <=
				 (uint64) NBuffers)
			janus_adjust_target((int64) rint(16 * PBM_JANUS_SCAN_WEIGHT));
	}
	return p_return;
}

/*
 * The page admitted to P K admissions ago, pinned (not tracked) if it is still
 * there, valid, clean, not in I/O, unpinned, in P, seen once and with a
 * usage_count of 0 or 1; NULL otherwise.  The ring only gives a hint: the word
 * of the buffer, checked under its header lock, says both whether the buffer
 * still holds that page and whether it was seen once.  Nothing is changed when
 * the page is refused.
 */
static BufferDesc *
janus_first_visit(uint64 *buf_state)
{
	uint32		k = JANUS_FIRST_K;
	uint64		total = pg_atomic_read_u64(&janus_first->count);
	uint32		id;
	BufferDesc *buf;
	uint64		state;
	uint64		old_state;
	bool		ok;

	if (total < k)
		return NULL;
	id = pg_atomic_read_u32(&janus_first->ids[total % k]);
	if (id == 0 || id > (uint32) NBuffers)
		return NULL;
	buf = GetBufferDescriptor(id - 1);

	state = LockBufHdr(buf);
	ok = BUF_STATE_GET_REFCOUNT(state) == 0 &&
		(state & (BM_TAG_VALID | BM_VALID)) == (BM_TAG_VALID | BM_VALID) &&
		(state & (BM_DIRTY | BM_IO_IN_PROGRESS)) == 0 &&
		BUF_STATE_GET_USAGECOUNT(state) <= 1 &&
		!pbm_janus_is_s(buf->buf_id) &&
		pg_atomic_read_u64(&janus_word[buf->buf_id]) == JANUS_WORD_ONCE(total - k + 1);
	if (!ok)
	{
		UnlockBufHdr(buf);
		return NULL;
	}

	/* pin it, as pbm_try_pin() does */
	old_state = UnlockBufHdrExt(buf, state, 0, 0, 1);
	*buf_state = (old_state & ~BM_LOCKED) + BUF_REFCOUNT_ONE;
	return buf;
}

/*
 * Victim of the point region, pinned but not tracked, or NULL when a whole
 * turn of the hand finds no candidate: the page admitted K admissions ago, then
 * the clock hand.  The hand stops at the first page seen once (or empty buffer)
 * with usage_count 0.  Of the reused pages with usage_count 0 only the one with
 * the highest score is kept (the first one, if equal); it goes when
 * PBM_JANUS_WINDOW of them were found, or after 64 * PBM_JANUS_WINDOW positions.
 */
BufferDesc *
pbm_janus_get_point(uint64 *buf_state)
{
	BufferDesc *best = NULL;
	BufferTag	best_tag;
	int64		best_score = 0;
	uint64		count;
	int			nreused = 0;	/* reused pages found since the last restart */
	int			npos = 0;		/* positions since the last restart */
	int			trycounter = NBuffers;
	BufferDesc *buf;

	buf = janus_first_visit(buf_state);
	if (buf != NULL)
		return buf;
	count = pg_atomic_read_u64(&janus_first->count);

	for (;;)
	{
		uint32		id = StrategyClockTick();
		bool		stop = false;

		buf = GetBufferDescriptor(id);
		npos++;

		if (pbm_janus_is_s(id))
			stop = (--trycounter <= 0);
		else
		{
			uint64		old_state = pg_atomic_read_u64(&buf->state);

			/* the same steps as the clock sweep of StrategyGetBuffer() */
			for (;;)
			{
				uint64		state = old_state;
				uint64		word;
				BufferTag	tag;
				int64		score;

				if (BUF_STATE_GET_REFCOUNT(state) != 0)
				{
					stop = (--trycounter <= 0);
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
					continue;
				}

				word = pg_atomic_read_u64(&janus_word[id]);
				if (!JANUS_IS_REUSED(word))
				{
					/* seen once, or empty: pin it if nothing changed */
					state += BUF_REFCOUNT_ONE;
					if (pg_atomic_compare_exchange_u64(&buf->state, &old_state,
													   state))
					{
						*buf_state = state;
						return buf;
					}
					continue;
				}

				nreused++;
				/* not pinned: a torn tag only makes pbm_try_pin() fail */
				tag = buf->tag;
				score = janus_score(word, tag.relNumber, count);
				if (best == NULL || score > best_score)
				{
					best = buf;
					best_score = score;
					best_tag = tag;
				}
				stop = (--trycounter <= 0);
				break;
			}
		}

		if (best != NULL &&
			(stop || nreused >= PBM_JANUS_WINDOW || npos >= 64 * PBM_JANUS_WINDOW))
		{
			if (pbm_try_pin(best, &best_tag, buf_state))
				return best;
			/* someone else took it: start over */
			best = NULL;
			nreused = 0;
			npos = 0;
		}
		if (stop)
			return NULL;
	}
}

/* Rehearse the hand of the point region from buffer 'start', for one turn */
void
pbm_janus_walk_init(PbmJanusWalk *walk, int start)
{
	walk->next = start;
	walk->left = NBuffers;
	walk->count = pg_atomic_read_u64(&janus_first->count);
	walk->best = -1;
	walk->best_score = 0;
	walk->nreused = 0;
	walk->npos = 0;
}

/*
 * The next buffer that the hand of pbm_janus_get_point() would choose, or -1
 * at the end of the turn (a window still open there is left undecided).  The
 * two must follow the same rule and the same limits.  A dirty page of S with
 * usage_count 0 found on the way is also returned, with *in_scan set: it is not
 * a victim of the hand, and the rehearsal goes on as if it was not returned.
 *
 * Nothing is locked, pinned or changed: no usage_count goes down and the hand
 * does not move.  An old value only makes the caller clean the wrong page.
 */
int
pbm_janus_next_victim(PbmJanusWalk *walk, bool *in_scan)
{
	int			id;

	*in_scan = false;

	for (;;)
	{
		uint64		state;
		uint64		word;
		int64		score;

		if (walk->best >= 0 &&
			(walk->nreused >= PBM_JANUS_WINDOW ||
			 walk->npos >= 64 * PBM_JANUS_WINDOW))
		{
			id = walk->best;
			break;
		}

		if (walk->left <= 0)
			return -1;
		walk->left--;
		walk->npos++;
		id = walk->next;
		if (++walk->next >= NBuffers)
			walk->next = 0;

		state = pg_atomic_read_u64(&GetBufferDescriptor(id)->state);
		if (BUF_STATE_GET_REFCOUNT(state) != 0 ||
			BUF_STATE_GET_USAGECOUNT(state) != 0)
			continue;

		if (pbm_janus_is_s(id))
		{
			if (state & BM_DIRTY)
			{
				*in_scan = true;
				return id;
			}
			continue;
		}

		word = pg_atomic_read_u64(&janus_word[id]);
		if (!JANUS_IS_REUSED(word))
			break;				/* seen once, or empty */

		walk->nreused++;
		score = janus_score(word, GetBufferDescriptor(id)->tag.relNumber,
							walk->count);
		if (walk->best < 0 || score > walk->best_score)
		{
			walk->best = id;
			walk->best_score = score;
		}
	}

	/* a victim: the hand starts over at the next position */
	walk->best = -1;
	walk->nreused = 0;
	walk->npos = 0;
	return id;
}

/*
 * Neither region gave a victim: the clock sweep of StrategyGetBuffer() over all
 * the buffers.
 */
BufferDesc *
pbm_janus_get_any(uint64 *buf_state)
{
	int			trycounter = NBuffers;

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

/* What the weights learned, for the LOG of a checkpoint */
void
pbm_janus_log_state(void)
{
	const int32 limit = PBM_JANUS_WEIGHT_LIMIT * JANUS_UNIT;
	int			above = 0;
	int			below = 0;
	int			at_limit = 0;

	for (int i = 0; i < PBM_JANUS_WEIGHT_SLOTS; i++)
		for (int c = 0; c < JANUS_CLASSES; c++)
		{
			int32		w = (int32) pg_atomic_read_u32(&janus_weights->weight[i][c]);

			above += w > JANUS_UNIT / 2;
			below += w < -JANUS_UNIT / 2;
			at_limit += w == limit || w == -limit;
		}

	ereport(LOG,
			(errmsg_internal("JANUS: early return rate = %.4f, of %d weights %d above +0.5, %d below -0.5, %d at the limit",
							 (double) pg_atomic_read_u32(&janus_weights->rate) / JANUS_UNIT,
							 PBM_JANUS_WEIGHT_SLOTS * JANUS_CLASSES,
							 above, below, at_limit)));
}
