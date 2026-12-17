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
 *	- Page read without a ring (a bitmap scan has none): a registered bitmap
 *	  scan still wants the block group (pbm_bg_wanted_by_bitmap()).  Refused
 *	  here it would go to the point region, which does not know when the scan
 *	  will use it.  Sequential scans alone do not count: the page was most
 *	  likely fetched through an index, which may come back to it soon, while a
 *	  sequential scan reads it again from its ring at a much lower cost.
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
 *	3. To free a buffer, the page admitted K admissions ago is tried first: it
 *	   goes if it is still seen once, clean, unpinned and with a usage_count of
 *	   at most 1.  K starts at NBuffers / 64 and adjusts itself between
 *	   NBuffers / 256 and NBuffers / 2 (see below).
 *	4. Otherwise the hand of CLOCK moves.  The first page seen once (or empty
 *	   buffer) with usage_count 0 goes.  If PBM_JANUS_WINDOW reused pages with
 *	   usage_count 0 are found before one, the one not accessed for the longest
 *	   time goes.
 *
 * All the state of a page of P is one 64-bit word, janus_word[buf_id]:
 *
 *	(n << 1)		seen once, admission number n (0 = not in the ring of the
 *					admissions: empty buffer, extension, private strategy ring,
 *					page of S)
 *	(c << 1) | 1	reused, c = number of admissions, plus one, at its last
 *					counted access
 *
 * so the clock of the point region is the number of admissions, and a hit takes
 * neither a lock nor the time.  The word is written when the page is loaded and
 * on its hits (pin held) and cleared when the page leaves the pool (buffer
 * header lock held, no other pin).  A ring with room for the largest K holds the
 * buffer ids of the last admissions, so a change of K moves nothing: it only
 * changes which entry is read.  The entries skipped when K shrinks are left to
 * the hand.  The ring only holds hints: the word, checked under the buffer
 * header lock, says whether the buffer still holds that page, and seen once.
 *
 * Ghosts: the policy leaves a ghost of every page it evicts (one entry per hash
 * slot and region: a fingerprint of the tag, how the page left and the eviction
 * count of the region).  A page of P leaves seen once, reused, or without a word
 * (0); its ghost also has the count of the evictions of P of that same kind
 * (janus_ghost_own).
 *
 * Size of K: a miss that consumes a ghost of P no older than NBuffers /
 * PBM_JANUS_RETURN_DIV evictions of its own kind moves K by PBM_JANUS_FIRST_STEP
 * pages: up if the page had left seen once (K was too short to see it again),
 * down if it had left reused (the pages seen once took too much room).
 *
 * Target of S: a miss on a ghost no older than NBuffers evictions of its region
 * says that region was too small: the target moves towards it.  A ghost of S
 * counts only if the page would have fit: the pages of S plus the evictions
 * since it left are at most NBuffers.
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
#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"

#include <math.h>

pg_atomic_uint32 *janus_is_s = NULL;

/*
 * Ghosts: NBuffers entries for each region, from the high to the low bits: 30
 * of fingerprint, 2 of how the page left and 32 of stamp (eviction count of the
 * region).  An entry in use is never 0, as no kind is 0.
 */
static pg_atomic_uint64 *janus_ghost = NULL;

/*
 * Ghosts of P only: count of the evictions of the same kind when the page left
 * (not set for JANUS_LEFT_NO_WORD).  Written before the entry of janus_ghost and
 * read after it.  The two are not read as one: if another page takes the slot in
 * between, the worst case is one wrong step of K.
 */
static pg_atomic_uint32 *janus_ghost_own = NULL;

#define JANUS_GHOST_SEED	UINT64CONST(0x4A414E5553)
#define JANUS_GHOST_FP_MASK	UINT64CONST(0xFFFFFFFC00000000)

/* How a page left its region */
#define JANUS_LEFT_ONCE		1	/* P, seen once */
#define JANUS_LEFT_REUSED	2	/* P, reused */
#define JANUS_LEFT_NO_WORD	3	/* P with word 0, or S */

#define JANUS_GHOST_ENTRY(fp, left, stamp) \
	((fp) | ((uint64) (left) << 32) | (uint32) (stamp))
#define JANUS_GHOST_LEFT(entry) ((int) (((entry) >> 32) & 3))

/*
 * Admissions to P: their count (the n-th one is admission number n), the
 * present K and the ring of the buffer ids (buf_id + 1, 0 = none) of the last
 * JANUS_FIRST_CAP ones, the n-th one at (n - 1) % JANUS_FIRST_CAP.  The count is
 * read on every hit of P and written on every admission, so it shares its cache
 * line neither with K nor with the ring.
 */
typedef struct JanusFirst
{
	pg_atomic_uint64 count;
	char		pad1[PG_CACHE_LINE_SIZE - sizeof(pg_atomic_uint64)];
	pg_atomic_uint32 k;
	char		pad2[PG_CACHE_LINE_SIZE - sizeof(pg_atomic_uint32)];
	pg_atomic_uint32 ids[FLEXIBLE_ARRAY_MEMBER];
} JanusFirst;

static JanusFirst *janus_first = NULL;

/* State of the page of each buffer in P (see the top of the file) */
static pg_atomic_uint64 *janus_word = NULL;

/* K: start and limits; the ring has room for the largest one */
#define JANUS_FIRST_START	((uint32) Max(1, NBuffers / 64))
#define JANUS_FIRST_MIN		((uint32) Max(1, NBuffers / 256))
#define JANUS_FIRST_MAX		((uint32) Max(1, NBuffers / 2))
#define JANUS_FIRST_CAP		JANUS_FIRST_MAX

#define JANUS_WORD_ONCE(n)		((uint64) (n) << 1)
#define JANUS_WORD_REUSED(c)	(((uint64) (c) << 1) | 1)
#define JANUS_IS_REUSED(word)	(((word) & 1) != 0)
#define JANUS_WORD_NUMBER(word) ((word) >> 1)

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
	ShmemRequestStruct(.name = "PBM JANUS Ghost Own Stamps",
					   .size = mul_size(sizeof(pg_atomic_uint32), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_ghost_own);
	ShmemRequestStruct(.name = "PBM JANUS First Visits",
					   .size = add_size(offsetof(JanusFirst, ids),
										mul_size(sizeof(pg_atomic_uint32), JANUS_FIRST_CAP)),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_first);
	ShmemRequestStruct(.name = "PBM JANUS Page Words",
					   .size = mul_size(sizeof(pg_atomic_uint64), NBuffers),
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_word);
}

void
pbm_janus_shmem_init(void)
{
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_is_s[i], 0);
	for (int64 i = 0; i < 2 * (int64) NBuffers; i++)
		pg_atomic_init_u64(&janus_ghost[i], 0);
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u32(&janus_ghost_own[i], 0);
	pg_atomic_init_u64(&janus_first->count, 0);
	pg_atomic_init_u32(&janus_first->k, JANUS_FIRST_START);
	for (uint32 i = 0; i < JANUS_FIRST_CAP; i++)
		pg_atomic_init_u32(&janus_first->ids[i], 0);
	for (int i = 0; i < NBuffers; i++)
		pg_atomic_init_u64(&janus_word[i], 0);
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

	/* a bulk read asks for another scan near, the others for a bitmap scan */
	if (load->group != NULL)
		load->to_scan = (io_context == IOCONTEXT_BULKREAD) ?
			pbm_bg_shared_soon(load->group) :
			pbm_bg_wanted_by_bitmap(load->group);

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
							JANUS_WORD_REUSED(n) : JANUS_WORD_ONCE(n));
		pg_atomic_write_u32(&janus_first->ids[(n - 1) % JANUS_FIRST_CAP],
							(uint32) buf->buf_id + 1);
	}
}

/*
 * A hit on a page of P (pinned).  A page seen once with fewer than
 * PBM_JANUS_BURST admissions after it is still in its first burst, and nothing
 * changes; an old value of the count just looks like that.  Otherwise the page
 * is reused as of now.  Concurrent hits store (almost) the same value, and the
 * pin keeps the page in the buffer, so a plain write is enough; it is skipped
 * when the word would not change, to leave its cache line shared.
 */
static void
janus_point_hit(int buf_id)
{
	uint64		word = pg_atomic_read_u64(&janus_word[buf_id]);
	uint64		count = pg_atomic_read_u64(&janus_first->count);
	uint64		reused = JANUS_WORD_REUSED(count + 1);

	if (!JANUS_IS_REUSED(word) && word != 0 &&
		count < JANUS_WORD_NUMBER(word) + PBM_JANUS_BURST)
		return;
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
							JANUS_WORD_REUSED(pg_atomic_read_u64(&janus_first->count) + 1));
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

	return ((uint64) fp << 32) & JANUS_GHOST_FP_MASK;
}

/*
 * The page is being evicted by the replacement policy (header lock held, no
 * other pin).  This must come before pbm_on_evict(), which clears the word of
 * the page and its region (pbm_janus_on_remove()).
 */
void
pbm_janus_on_victim(BufferDesc *buf, uint32 hashcode)
{
	int			region = pbm_janus_is_s(buf->buf_id) ? 1 : 0;
	uint32		slot = hashcode % NBuffers;
	int			left = JANUS_LEFT_NO_WORD;
	uint32		stamp;

	if (region == 0)
	{
		uint64		word = pg_atomic_read_u64(&janus_word[buf->buf_id]);

		if (word != 0)
		{
			left = JANUS_IS_REUSED(word) ? JANUS_LEFT_REUSED : JANUS_LEFT_ONCE;
			stamp = pg_atomic_fetch_add_u32(&pbm->janus_evict_own[left - 1], 1);
			pg_atomic_write_u32(&janus_ghost_own[slot], stamp);
			pg_write_barrier();	/* the own stamp before the entry */
		}
	}

	stamp = (uint32) pg_atomic_fetch_add_u64(&pbm->janus_evict_count[region], 1);
	pg_atomic_write_u64(&janus_ghost[(int64) region * NBuffers + slot],
						JANUS_GHOST_ENTRY(janus_ghost_fingerprint(&buf->tag),
										  left, stamp));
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

/* Move K by 'delta' pages, within its limits */
static void
janus_adjust_first(int delta)
{
	uint32		old = pg_atomic_read_u32(&janus_first->k);
	uint32		new;

	do
	{
		new = (uint32) Max((int64) JANUS_FIRST_MIN,
						   Min((int64) JANUS_FIRST_MAX, (int64) old + delta));
	} while (new != old &&
			 !pg_atomic_compare_exchange_u32(&janus_first->k, &old, new));
}

/*
 * A page is about to be read: was it evicted from a region not long ago?
 * Returns true when this backend consumed a recent ghost of P (a ghost of S
 * neither grants nor cancels it).  S grows only for a page that would have fit
 * in the pool with the present pages of S.  A page read into the ring of a bulk
 * read does not enter P, so its ghost of P stays; its ghost of S counts: it is
 * how the last of the scans that share a page says that S was too small.  A
 * ghost of P that is also recent among those of its own kind moves K.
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
		uint32		own = 0;
		uint32		age;

		/* the fingerprint can be 0, a used entry cannot */
		if (entry == 0 || (entry & JANUS_GHOST_FP_MASK) != fp)
			continue;
		if (region == 0)
		{
			pg_read_barrier();	/* the entry before the own stamp */
			own = pg_atomic_read_u32(&janus_ghost_own[hashcode % NBuffers]);
		}
		age = (uint32) pg_atomic_read_u64(&pbm->janus_evict_count[region]) -
			(uint32) entry;
		/* only the one who empties the entry counts the hit */
		if (age > (uint32) NBuffers ||
			!pg_atomic_compare_exchange_u64(slot, &entry, 0))
			continue;

		if (region == 0)
		{
			int			left = JANUS_GHOST_LEFT(entry);

			p_return = true;
			janus_adjust_target(-16);
			if (left != JANUS_LEFT_NO_WORD &&
				pg_atomic_read_u32(&pbm->janus_evict_own[left - 1]) - own <=
				(uint32) (NBuffers / PBM_JANUS_RETURN_DIV))
				janus_adjust_first(left == JANUS_LEFT_ONCE ?
								   PBM_JANUS_FIRST_STEP : -PBM_JANUS_FIRST_STEP);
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
	uint32		k = pg_atomic_read_u32(&janus_first->k);	/* read only once */
	uint64		total = pg_atomic_read_u64(&janus_first->count);
	uint32		id;
	BufferDesc *buf;
	uint64		state;
	uint64		old_state;
	bool		ok;

	if (total < k)
		return NULL;
	id = pg_atomic_read_u32(&janus_first->ids[(total - k) % JANUS_FIRST_CAP]);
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
 * the oldest access is kept; it goes when PBM_JANUS_WINDOW of them were found,
 * or after 64 * PBM_JANUS_WINDOW positions.
 */
BufferDesc *
pbm_janus_get_point(uint64 *buf_state)
{
	BufferDesc *oldest = NULL;
	BufferTag	oldest_tag;
	uint64		oldest_word = 0;
	int			nreused = 0;	/* reused pages found since the last restart */
	int			npos = 0;		/* positions since the last restart */
	int			trycounter = NBuffers;
	BufferDesc *buf;

	buf = janus_first_visit(buf_state);
	if (buf != NULL)
		return buf;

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
				if (oldest == NULL || word < oldest_word)
				{
					oldest = buf;
					oldest_word = word;
					/* not pinned: a torn tag only makes pbm_try_pin() fail */
					oldest_tag = buf->tag;
				}
				stop = (--trycounter <= 0);
				break;
			}
		}

		if (oldest != NULL &&
			(stop || nreused >= PBM_JANUS_WINDOW || npos >= 64 * PBM_JANUS_WINDOW))
		{
			if (pbm_try_pin(oldest, &oldest_tag, buf_state))
				return oldest;
			/* someone else took it: start over */
			oldest = NULL;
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
	walk->oldest = -1;
	walk->oldest_word = 0;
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

		if (walk->oldest >= 0 &&
			(walk->nreused >= PBM_JANUS_WINDOW ||
			 walk->npos >= 64 * PBM_JANUS_WINDOW))
		{
			id = walk->oldest;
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
		if (walk->oldest < 0 || word < walk->oldest_word)
		{
			walk->oldest = id;
			walk->oldest_word = word;
		}
	}

	/* a victim: the hand starts over at the next position */
	walk->oldest = -1;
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

/* State of the policy in the server log, once per checkpoint */
void
pbm_janus_log_state(void)
{
	ereport(LOG,
			(errmsg_internal("JANUS: first visits K = %u of %d buffers, scan region target = %u, scan region pages = %u",
							 pg_atomic_read_u32(&janus_first->k), NBuffers,
							 (uint32) (pg_atomic_read_u64(&pbm->janus_target_x16) / 16),
							 pg_atomic_read_u32(&pbm->janus_s_count))));
}
