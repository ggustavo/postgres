/*-------------------------------------------------------------------------
 *
 * janus_scan.c
 *	  JANUS: what the running table scans still have to read, and what all of them passed.
 *
 * A sequential, parallel or bitmap scan of a table that does not fit well in the
 * pool (the limit above which heapam.c gives it a ring) says where it starts, and
 * its position each time that it comes to another group of blocks.  From these few
 * numbers janus_scan_outlook() computes which scans still have to read a page, and
 * when the first of them will come to it.
 *
 * Each scan has a bitmap too, with a bit per group of blocks that it passed, or does not
 * want.  The AND of those of one table are the groups that no running scan will read
 * (janus_passed_begin).  The bitmaps have all the same size: in a table of more than
 * JANUS_PASSED_GROUPS groups, a bit stands for 2, 4, 8, ... of them.  One table for each
 * place has this, the first one that is scanned; another one with the same place waits
 * until that has no scans.  A mistake here is only a page that is looked at in vain:
 * janus.c asks janus_scan_outlook() before it leaves.
 *
 * The running scans are in shared memory, in one list per place of a table.  The
 * lock of a place is taken when a scan starts or ends.  Who only walks the list does
 * not take it, unless the version of the list changed meanwhile: then what it read may
 * be of any scan, and it reads again.  The numbers that move are atomics, read one by
 * one: a scan that moves meanwhile can only make an estimate wrong for a moment.
 *
 * If there is no room for one more scan, it is not followed, and nothing else
 * changes for it.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/janus_scan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/relscan.h"
#include "access/tableam.h"
#include "miscadmin.h"
#include "nodes/tidbitmap.h"
#include "storage/bufmgr.h"
#include "storage/janus.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "storage/subsystems.h"
#include "utils/rel.h"
#include "utils/resowner.h"

#define JANUS_SCANS_MIN		256		/* scans followed at the same time, or two */
#define JANUS_SCANS			Max(JANUS_SCANS_MIN, 2 * MaxBackends)	/* per process */
#define JANUS_SHARES		32		/* participants followed in one parallel scan */
#define JANUS_READ_AHEAD	8		/* groups that a scan may read before it says so */
#define JANUS_GROUP_BLOCKS	(1 << JANUS_GROUP_SHIFT)
#define JANUS_PASSED_WORDS	256		/* of 64 bits: 16 GB, with a group per bit */
#define JANUS_PASSED_GROUPS (64 * JANUS_PASSED_WORDS)

/* blocks per nanosecond, until a scan ends: 0.8 GB/s */
#define JANUS_FIRST_SPEED	0.0001f
#define JANUS_SPEED_KEEP	0.85f	/* and then this is kept of the last value */

typedef enum JanusScanType
{
	JANUS_SEQ, JANUS_PARALLEL, JANUS_BITMAP
} JanusScanType;

/* the blocks that a participant of a parallel scan took last, from the start of it */
typedef struct JanusShare
{
	pg_atomic_uint64 pos,		/* the next one that it reads */
				end;
	pg_atomic_uint32 owner;		/* its ProcNumber */
} JanusShare;

typedef struct JanusScan
{
	/* these do not change while the scan is in a list */
	int			next;			/* in the list of its place, or of the free ones; or -1 */
	uint32		place;
	JanusScanType type;
	RelFileLocator rlocator;
	ProcNumber	owner,
				leader;			/* of the owner, if it is of a parallel query */
	bool		again;			/* not the first round of a sequential scan: a loop */
	uint32		shift;			/* 2^shift groups for each bit of passed, */
	uint32		words;			/* and so many words of it */
	BlockNumber start_block,
				nblocks;
	uint32		first_group,	/* of a bitmap, */
				last_group,
				bitmap_blocks;	/* and how many blocks it has */

	pg_atomic_uint64 id;		/* of this use of the entry; 0: free */
	pg_atomic_uint32 speed;		/* blocks per nanosecond, a float */
	pg_atomic_uint32 blocks_scanned;
	pg_atomic_uint32 group;		/* of a bitmap: where it is, JANUS_NO_GROUP at the end */
	pg_atomic_uint64 allocated; /* of a parallel scan: blocks that somebody took, */
	pg_atomic_uint32 nshares;	/* and who, maybe more than JANUS_SHARES */
	JanusShare	share[JANUS_SHARES];
	pg_atomic_uint64 passed[JANUS_PASSED_WORDS];
} JanusScan;

#define JANUS_NO_GROUP		PG_UINT32_MAX

typedef struct JanusScanPlace
{
	LWLock		lock;			/* to change the list */
	pg_atomic_uint32 version;	/* odd while it changes */
	int			first;			/* scan, or -1 */
	pg_atomic_uint32 nscans;	/* read without the lock: there are none, most times */
	pg_atomic_uint32 nstarts;	/* scans that started here */

	/* the table whose groups are followed; changes with the lock held */
	RelFileLocator rlocator;
	uint32		shift;
	pg_atomic_uint32 npassed;	/* groups that a scan passed, and scans that ended */
	pg_atomic_uint32 none_at;	/* npassed when no group was found, plus 1 */
	pg_atomic_uint64 present[JANUS_PASSED_WORDS];	/* a bit as in passed, not set: no
													 * page worth a look */
} JanusScanPlace;

typedef union JanusScanPlacePadded
{
	JanusScanPlace p;
	char		pad[TYPEALIGN(PG_CACHE_LINE_SIZE, sizeof(JanusScanPlace))];
} JanusScanPlacePadded;

typedef struct JanusScanShared
{
	JanusScanPlacePadded place[JANUS_TABLES];
	slock_t		free_lock;
	int			first_free;
	uint64		last_id;		/* both under free_lock */
	pg_atomic_uint64 scanned;	/* a bit per place with scans, */
	pg_atomic_uint64 by_bitmap; /* and per place where the last one has a bitmap */
	pg_atomic_uint32 first_speed;	/* of a scan that starts, a float */
	JanusScan	scan[FLEXIBLE_ARRAY_MEMBER];
} JanusScanShared;

static JanusScanShared *scans = NULL;

/*-------------------------------------------------------------------------
 * Shared memory
 *-------------------------------------------------------------------------
 */
static void JanusScanShmemRequest(void *arg);
static void JanusScanShmemInit(void *arg);

const ShmemCallbacks JanusScanShmemCallbacks = {
	.request_fn = JanusScanShmemRequest,
	.init_fn = JanusScanShmemInit,
};

static inline float
scan_float(pg_atomic_uint32 *p)
{
	const uint32 bits = pg_atomic_read_u32(p);
	float		f;

	memcpy(&f, &bits, sizeof(f));
	return f;
}

static inline uint32
scan_bits(float f)
{
	uint32		bits;

	memcpy(&bits, &f, sizeof(bits));
	return bits;
}

static void
JanusScanShmemRequest(void *arg)
{
	ShmemRequestStruct(.name = "JANUS Table Scans",
					   .size = offsetof(JanusScanShared, scan) + JANUS_SCANS * sizeof(JanusScan),
					   .ptr = (void **) &scans);
}

static void
JanusScanShmemInit(void *arg)
{
	const int	nscans = JANUS_SCANS;
	const int	tranche = LWLockNewTrancheId("JanusScans");

	memset(scans, 0, offsetof(JanusScanShared, scan) + nscans * sizeof(JanusScan));
	for (int i = 0; i < JANUS_TABLES; i++)
	{
		LWLockInitialize(&scans->place[i].p.lock, tranche);
		scans->place[i].p.first = -1;
		pg_atomic_init_u32(&scans->place[i].p.version, 0);
		pg_atomic_init_u32(&scans->place[i].p.nscans, 0);
		pg_atomic_init_u32(&scans->place[i].p.nstarts, 0);
		pg_atomic_init_u32(&scans->place[i].p.npassed, 0);
		pg_atomic_init_u32(&scans->place[i].p.none_at, 0);
		for (int w = 0; w < JANUS_PASSED_WORDS; w++)
			pg_atomic_init_u64(&scans->place[i].p.present[w], 0);
	}
	pg_atomic_init_u64(&scans->scanned, 0);
	pg_atomic_init_u64(&scans->by_bitmap, 0);
	SpinLockInit(&scans->free_lock);
	scans->first_free = 0;
	pg_atomic_init_u32(&scans->first_speed, scan_bits(JANUS_FIRST_SPEED));
	for (int i = 0; i < nscans; i++)
	{
		JanusScan  *s = &scans->scan[i];

		s->next = i + 1 < nscans ? i + 1 : -1;
		pg_atomic_init_u64(&s->id, 0);
		pg_atomic_init_u32(&s->speed, 0);
		pg_atomic_init_u32(&s->blocks_scanned, 0);
		pg_atomic_init_u32(&s->group, 0);
		pg_atomic_init_u64(&s->allocated, 0);
		pg_atomic_init_u32(&s->nshares, 0);
		for (int j = 0; j < JANUS_SHARES; j++)
		{
			pg_atomic_init_u64(&s->share[j].pos, 0);
			pg_atomic_init_u64(&s->share[j].end, 0);
			pg_atomic_init_u32(&s->share[j].owner, 0);
		}
		for (int w = 0; w < JANUS_PASSED_WORDS; w++)
			pg_atomic_init_u64(&s->passed[w], 0);
	}
}

/*-------------------------------------------------------------------------
 * The bitmaps
 *-------------------------------------------------------------------------
 */

/* the bit of a group, in the bitmap of a table where each one stands for 2^shift */
static inline bool
scan_set_bit(pg_atomic_uint64 *bits, uint32 bit, bool on)
{
	const uint64 mask = UINT64CONST(1) << (bit % 64);

	if (bit >= JANUS_PASSED_GROUPS ||
		((pg_atomic_read_u64(&bits[bit / 64]) & mask) != 0) == on)
		return false;
	if (on)
		pg_atomic_fetch_or_u64(&bits[bit / 64], mask);
	else
		pg_atomic_fetch_and_u64(&bits[bit / 64], ~mask);
	return true;
}

/* the scan passed this group, or all those of its bit */
static void
scan_passed(JanusScan *scan, uint32 bit)
{
	JanusScanPlace *place = &scans->place[scan->place].p;

	(void) scan_set_bit(scan->passed, bit, true);
	if (RelFileLocatorEquals(place->rlocator, scan->rlocator))
		pg_atomic_fetch_add_u32(&place->npassed, 1);
}

/* and those from one group to another one, that may be before it, after the last one */
static void
scan_passed_range(JanusScan *scan, uint32 from, uint32 to)
{
	const uint32 nbits = (JANUS_GROUP(scan->nblocks - 1) >> scan->shift) + 1;

	from >>= scan->shift;
	to >>= scan->shift;
	while (from != to && from < nbits && to < nbits)
	{
		scan_passed(scan, from);
		if (++from == nbits)
			from = 0;
	}
}

/* a new scan, not in a list yet: nothing passed, but what is after the end of the table */
static void
scan_passed_init(JanusScan *scan, const JanusLocalScan *local)
{
	const uint32 ngroups = JANUS_GROUP(scan->nblocks - 1) + 1;
	uint32		nbits;

	scan->shift = 0;
	while ((ngroups - 1) >> scan->shift >= JANUS_PASSED_GROUPS)
		scan->shift++;
	nbits = ((ngroups - 1) >> scan->shift) + 1;
	scan->words = (nbits + 63) / 64;
	for (uint32 w = 0; w < scan->words; w++)
	{
		uint64		bits = 0;

		if (scan->type == JANUS_BITMAP)
			bits = PG_UINT64_MAX;
		else if (w == nbits / 64)
			bits = PG_UINT64_MAX << (nbits % 64);
		pg_atomic_write_u64(&scan->passed[w], bits);
	}
	if (scan->type == JANUS_BITMAP)
		for (int i = 0; i < local->ngroups; i++)
			(void) scan_set_bit(scan->passed, local->groups[i].group >> scan->shift, false);
}

/*-------------------------------------------------------------------------
 * The scans start and end
 *-------------------------------------------------------------------------
 */
static void janus_scan_release(Datum res);

/* an error may leave a scan without its end */
static const ResourceOwnerDesc janus_scan_resowner_desc =
{
	.name = "JANUS table scan",
	.release_phase = RESOURCE_RELEASE_BEFORE_LOCKS,
	.release_priority = RELEASE_PRIO_FIRST,
	.ReleaseResource = janus_scan_release,
	.DebugPrint = NULL
};

/*
 * Is it worth to follow the scans of the table?  The limit is the one above which the
 * scans use a ring: the pages of a smaller table are like any other.  Temporary tables
 * are not in shared buffers.
 */
static bool
scan_is_followed(Relation rel, BlockNumber nblocks)
{
	return nblocks > NBuffers / 4 && nblocks > JANUS_GROUP_BLOCKS &&
		!RelationUsesLocalBuffers(rel);
}

/*
 * Around a change of the list, with its lock held.  Who only reads it does so without
 * the lock, and again with it if the version changed meanwhile.
 */
static inline void
scan_list_changes(JanusScanPlace *place)
{
	pg_atomic_write_u32(&place->version, pg_atomic_read_u32(&place->version) + 1);
	pg_write_barrier();
}

static inline void
scan_list_changed(JanusScanPlace *place)
{
	pg_write_barrier();
	pg_atomic_write_u32(&place->version, pg_atomic_read_u32(&place->version) + 1);
}

/* take the scan out of its list, and free it */
static void
scan_remove(JanusScan *scan)
{
	JanusScanPlace *place = &scans->place[scan->place].p;
	const int	index = scan - scans->scan;
	int		   *link;

	LWLockAcquire(&place->lock, LW_EXCLUSIVE);
	for (link = &place->first; *link != index; link = &scans->scan[*link].next)
		Assert(*link >= 0);
	scan_list_changes(place);
	*link = scan->next;
	if (pg_atomic_sub_fetch_u32(&place->nscans, 1) == 0)
		pg_atomic_fetch_and_u64(&scans->scanned, ~(UINT64CONST(1) << scan->place));
	if (RelFileLocatorEquals(place->rlocator, scan->rlocator))
		pg_atomic_fetch_add_u32(&place->npassed, 1);
	pg_atomic_write_u64(&scan->id, 0);
	scan_list_changed(place);
	LWLockRelease(&place->lock);

	SpinLockAcquire(&scans->free_lock);
	scan->next = scans->first_free;
	scans->first_free = index;
	SpinLockRelease(&scans->free_lock);
}

static void
janus_scan_release(Datum res)
{
	scan_remove((JanusScan *) DatumGetPointer(res));
}

/* the process that this one works for */
static inline ProcNumber
scan_leader(void)
{
	return MyProc->lockGroupLeader != NULL ? GetNumberFromPGProc(MyProc->lockGroupLeader) : MyProcNumber;
}

/*
 * A new scan, with all its numbers but not in a list yet, or NULL if there is no
 * room.  The caller has made room in the resource owner.
 */
static JanusScan *
scan_new(Relation rel, JanusScanType type, BlockNumber startblock, BlockNumber nblocks)
{
	JanusScan  *scan = NULL;
	uint64		id = 0;

	SpinLockAcquire(&scans->free_lock);
	if (scans->first_free >= 0)
	{
		scan = &scans->scan[scans->first_free];
		scans->first_free = scan->next;
		id = ++scans->last_id;
	}
	SpinLockRelease(&scans->free_lock);
	if (scan == NULL)
		return NULL;

	scan->place = janus_table_place(rel->rd_locator.relNumber);
	scan->type = type;
	scan->rlocator = rel->rd_locator;
	scan->owner = MyProcNumber;
	scan->leader = scan_leader();
	scan->again = false;
	scan->start_block = startblock;
	scan->nblocks = nblocks;
	pg_atomic_write_u32(&scan->speed, pg_atomic_read_u32(&scans->first_speed));
	pg_atomic_write_u32(&scan->blocks_scanned, 0);
	pg_atomic_write_u64(&scan->allocated, 0);
	pg_atomic_write_u32(&scan->nshares, 0);
	for (int i = 0; i < JANUS_SHARES; i++)
	{
		pg_atomic_write_u64(&scan->share[i].pos, 0);
		pg_atomic_write_u64(&scan->share[i].end, 0);
		pg_atomic_write_u32(&scan->share[i].owner, (uint32) INVALID_PROC_NUMBER);
	}
	pg_atomic_write_u64(&scan->id, id);
	return scan;
}

/*
 * The groups of this table are followed from now on, if there are no scans of the one
 * that the place had until now.  All of them may have pages.  With the lock held.
 */
static void
scan_place_table(JanusScanPlace *place, const JanusScan *scan)
{
	if (RelFileLocatorEquals(place->rlocator, scan->rlocator) && place->shift == scan->shift)
		return;
	for (int i = place->first; i >= 0; i = scans->scan[i].next)
		if (RelFileLocatorEquals(scans->scan[i].rlocator, place->rlocator))
			return;
	place->rlocator = scan->rlocator;
	place->shift = scan->shift;
	pg_atomic_write_u32(&place->none_at, 0);
	for (int w = 0; w < JANUS_PASSED_WORDS; w++)
		pg_atomic_write_u64(&place->present[w], PG_UINT64_MAX);
}

/* the others see it from now on */
static void
scan_add(JanusScan *scan, JanusLocalScan *local)
{
	JanusScanPlace *place = &scans->place[scan->place].p;
	const uint64 bit = UINT64CONST(1) << scan->place;

	scan_passed_init(scan, local);
	LWLockAcquire(&place->lock, LW_EXCLUSIVE);
	scan_list_changes(place);
	scan_place_table(place, scan);
	pg_atomic_fetch_add_u32(&place->nstarts, 1);
	scan->next = place->first;
	place->first = scan - scans->scan;
	pg_atomic_fetch_add_u32(&place->nscans, 1);
	pg_atomic_fetch_or_u64(&scans->scanned, bit);
	if (scan->type == JANUS_BITMAP)
		pg_atomic_fetch_or_u64(&scans->by_bitmap, bit);
	else
		pg_atomic_fetch_and_u64(&scans->by_bitmap, ~bit);
	scan_list_changed(place);
	LWLockRelease(&place->lock);

	ResourceOwnerRemember(CurrentResourceOwner, PointerGetDatum(scan), &janus_scan_resowner_desc);
	local->scan = scan;
	local->id = pg_atomic_read_u64(&scan->id);
	local->owner = CurrentResourceOwner;
	local->last_time = janus_clock_ns();
	local->last_pos = scan->start_block;
}

/* a sequential scan of the main fork starts, or starts again */
void
janus_scan_begin(Relation rel, BlockNumber startblock, BlockNumber nblocks,
				 JanusLocalScan *local)
{
	JanusScan  *scan;

	Assert(local->scan == NULL);
	if (!scan_is_followed(rel, nblocks))
		return;
	ResourceOwnerEnlarge(CurrentResourceOwner);
	scan = scan_new(rel, JANUS_SEQ, startblock, nblocks);
	if (scan != NULL)
	{
		scan->again = local->ended;
		scan_add(scan, local);
	}
}

/*
 * The leader starts a parallel scan, before its workers.  The block where it starts
 * is settled now, as its first participant would do.
 */
void
janus_scan_begin_parallel(Relation rel, ParallelBlockTableScanDesc pbscan,
						  JanusLocalScan *local)
{
	ParallelBlockTableScanWorkerData none;
	JanusScan  *scan;

	Assert(local->scan == NULL);
	pbscan->janus_scan = NULL;
	if (pbscan->phs_numblock != InvalidBlockNumber ||
		!scan_is_followed(rel, pbscan->phs_nblocks))
		return;
	table_block_parallelscan_startblock_init(rel, &none, pbscan,
											 InvalidBlockNumber, InvalidBlockNumber);
	ResourceOwnerEnlarge(CurrentResourceOwner);
	scan = scan_new(rel, JANUS_PARALLEL, pbscan->phs_startblock, pbscan->phs_nblocks);
	if (scan == NULL)
		return;
	scan_add(scan, local);
	pbscan->janus_scan_id = local->id;
	pbscan->janus_scan = scan;
}

/* a bitmap scan starts, in the process that made the bitmap */
void
janus_scan_begin_bitmap(Relation rel, TIDBitmap *tbm, dsa_area *dsa, bool parallel,
						JanusLocalScan *local)
{
	const BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
	TBMIterator it;
	TBMIterateResult res;
	dsa_pointer shared = InvalidDsaPointer;
	JanusBitmapGroup *groups;
	int			n = 0,
				size = 64;
	uint32		blocks = 0;
	JanusScan  *scan;

	Assert(local->scan == NULL);
	if (!scan_is_followed(rel, nblocks))
		return;

	/* a parallel bitmap is read with an iterator apart from that of the scan */
	if (parallel)
	{
		shared = tbm_prepare_shared_iterate(tbm);
		it = tbm_begin_iterate(tbm, dsa, shared);
	}
	else
		it = tbm_begin_iterate(tbm, NULL, InvalidDsaPointer);
	groups = palloc_array(JanusBitmapGroup, size);
	while (tbm_iterate(&it, &res))
	{
		const uint32 group = JANUS_GROUP(res.blockno);

		CHECK_FOR_INTERRUPTS();
		if (n == 0 || groups[n - 1].group != group)
		{
			if (n == size)
			{
				size *= 2;
				groups = repalloc_array(groups, JanusBitmapGroup, size);
			}
			groups[n++] = (JanusBitmapGroup) {group, 0};
		}
		groups[n - 1].nblocks++;
		blocks++;
	}
	tbm_end_iterate(&it);
	if (DsaPointerIsValid(shared))
		tbm_free_shared_area(dsa, shared);

	/* nothing to read, or the table grew meanwhile */
	if (n == 0 || groups[n - 1].group > JANUS_GROUP(nblocks - 1))
	{
		pfree(groups);
		return;
	}
	ResourceOwnerEnlarge(CurrentResourceOwner);
	scan = scan_new(rel, JANUS_BITMAP, 0, nblocks);
	if (scan == NULL)
	{
		pfree(groups);
		return;
	}
	scan->first_group = groups[0].group;
	scan->last_group = groups[n - 1].group;
	scan->bitmap_blocks = blocks;
	pg_atomic_write_u32(&scan->group, groups[0].group);
	local->groups = groups;
	local->ngroups = n;
	local->cur = 0;
	scan_add(scan, local);
}

/* the entry may have been released, with the resource owner of a subtransaction */
static inline bool
scan_is_live(JanusLocalScan *local)
{
	return local->scan != NULL && pg_atomic_read_u64(&local->scan->id) == local->id;
}

/* the scan is over, or will start again */
void
janus_scan_end(JanusLocalScan *local)
{
	JanusScan  *scan = local->scan;

	local->ended = true;
	if (scan == NULL)
		return;
	if (scan_is_live(local))
	{
		/* a parallel scan does not measure its speed */
		if (scan->type != JANUS_PARALLEL &&
			pg_atomic_read_u32(&scan->blocks_scanned) > JANUS_GROUP_BLOCKS)
			pg_atomic_write_u32(&scans->first_speed,
								scan_bits(scan_float(&scans->first_speed) * JANUS_SPEED_KEEP +
										  scan_float(&scan->speed) * (1.f - JANUS_SPEED_KEEP)));
		ResourceOwnerForget(local->owner, PointerGetDatum(scan), &janus_scan_resowner_desc);
		scan_remove(scan);
	}
	if (local->groups != NULL)
		pfree(local->groups);
	local->groups = NULL;
	local->scan = NULL;
}

/*-------------------------------------------------------------------------
 * The scans move
 *-------------------------------------------------------------------------
 */

/* so many blocks more, since the last time that it moved */
static void
scan_advance(JanusLocalScan *local, BlockNumber block, uint32 blocks)
{
	JanusScan  *scan = local->scan;
	const uint64 now = janus_clock_ns();
	const uint64 elapsed = Max(now - local->last_time, 1);

	/* only this process writes them */
	pg_atomic_write_u32(&scan->blocks_scanned, pg_atomic_read_u32(&scan->blocks_scanned) + blocks);
	pg_atomic_write_u32(&scan->speed, scan_bits((float) blocks / (float) elapsed));
	local->last_time = now;
	local->last_pos = block;
}

/* a sequential scan came to this block, of another group */
void
janus_scan_moved(JanusLocalScan *local, BlockNumber block)
{
	const BlockNumber last_pos = local->last_pos;

	if (local->scan->type != JANUS_SEQ || !scan_is_live(local))
		return;
	/* at the end of the table it goes on from its first block */
	scan_advance(local, block, block > local->last_pos ? block - local->last_pos :
				 block + local->scan->nblocks - local->last_pos);
	scan_passed_range(local->scan, JANUS_GROUP(last_pos), JANUS_GROUP(block));
}

/* and a bitmap scan */
void
janus_scan_moved_bitmap(JanusLocalScan *local, BlockNumber block)
{
	const uint32 group = JANUS_GROUP(block);
	uint32		blocks = 0;
	int			cur;

	/* it did not leave its first group yet */
	if (group == local->groups[0].group || !scan_is_live(local))
		return;
	cur = local->cur;
	while (local->cur < local->ngroups && group > local->groups[local->cur].group)
		blocks += local->groups[local->cur++].nblocks;
	scan_advance(local, block, blocks);
	pg_atomic_write_u32(&local->scan->group, local->cur < local->ngroups ?
						local->groups[local->cur].group : JANUS_NO_GROUP);
	for (; cur < local->cur; cur++)
	{
		const uint32 shift = local->scan->shift,
					bit = local->groups[cur].group >> shift;

		/* the last one of its bit */
		if (cur + 1 == local->ngroups || local->groups[cur + 1].group >> shift != bit)
			scan_passed(local->scan, bit);
	}
}

/* the block's place in the order of the scan, which may start in the middle */
static inline uint64
scan_offset(const JanusScan *scan, BlockNumber block)
{
	return block >= scan->start_block ? block - scan->start_block :
		(uint64) block + scan->nblocks - scan->start_block;
}

/* the bit of the group where a block, from the start of the scan, is */
static inline uint32
scan_bit_at(const JanusScan *scan, uint64 offset)
{
	return JANUS_GROUP((uint32) ((scan->start_block + offset) % scan->nblocks)) >> scan->shift;
}

/*
 * A participant left the blocks of this bit: the scan passed them, unless they were not
 * all taken, or somebody still has some to read.
 */
static void
scan_share_left(JanusScan *scan, uint32 bit)
{
	const uint64 first = (uint64) bit << (scan->shift + JANUS_GROUP_SHIFT),
				last = Min(((uint64) (bit + 1) << (scan->shift + JANUS_GROUP_SHIFT)) - 1, scan->nblocks - 1),
				allocated = pg_atomic_read_u64(&scan->allocated),
				offset = scan_offset(scan, first);
	const uint32 nshares = Min(pg_atomic_read_u32(&scan->nshares), JANUS_SHARES);

	if (offset >= allocated || scan_offset(scan, last) >= allocated)
		return;
	/* shares may meet inside of it, and one of them come to it much later */
	for (uint32 i = 0; i < nshares; i++)
	{
		const uint64 pos = pg_atomic_read_u64(&scan->share[i].pos),
					end = pg_atomic_read_u64(&scan->share[i].end);

		if ((pos < end && scan_bit_at(scan, pos) == bit) || (offset >= pos && offset < end))
			return;
	}
	scan_passed(scan, bit);
}

/* a participant of a parallel scan took the blocks from first to end - 1 */
void
janus_scan_share_taken(ParallelBlockTableScanDesc pbscan, ParallelBlockTableScanWorker worker,
					   uint64 first, uint64 end)
{
	JanusScan  *scan = pbscan->janus_scan;
	uint64		allocated;
	JanusShare *share;
	bool		had;
	uint32		left = 0;

	if (pg_atomic_read_u64(&scan->id) != pbscan->janus_scan_id)
		return;
	allocated = pg_atomic_read_u64(&scan->allocated);
	while (end > allocated &&
		   !pg_atomic_compare_exchange_u64(&scan->allocated, &allocated, end))
		;
	had = worker->janus_share != 0;
	if (!had)
	{
		worker->janus_share = pg_atomic_add_fetch_u32(&scan->nshares, 1);
		worker->janus_last_block = InvalidBlockNumber;
	}
	/* what one participant too many reads counts as read already */
	if (worker->janus_share > JANUS_SHARES)
		return;
	share = &scan->share[worker->janus_share - 1];
	if (had)
		left = scan_bit_at(scan, pg_atomic_read_u64(&share->pos));
	pg_atomic_write_u32(&share->owner, (uint32) MyProcNumber);
	pg_atomic_write_u64(&share->pos, first);
	pg_atomic_write_u64(&share->end, end);
	if (had)
		scan_share_left(scan, left);
}

/* and now it reads this block; called once per group, or when it is not the next one */
void
janus_scan_share_moved(ParallelBlockTableScanDesc pbscan, ParallelBlockTableScanWorker worker,
					   BlockNumber block)
{
	JanusScan  *scan = pbscan->janus_scan;
	JanusShare *share;
	uint32		left;

	if (worker->janus_share == 0 || worker->janus_share > JANUS_SHARES ||
		pg_atomic_read_u64(&scan->id) != pbscan->janus_scan_id)
		return;
	share = &scan->share[worker->janus_share - 1];
	left = scan_bit_at(scan, pg_atomic_read_u64(&share->pos));
	pg_atomic_write_u64(&share->pos, scan_offset(scan, block));
	if (left != JANUS_GROUP(block) >> scan->shift)
		scan_share_left(scan, left);
}

/*-------------------------------------------------------------------------
 * What the scans want
 *-------------------------------------------------------------------------
 */

/*
 * Is it by this scan that the process reads the block now?  A scan tells its position
 * once per group and reads some groups ahead of it, so the block would seem to be
 * still to come.  In a parallel scan no other process reads the same block.
 */
static bool
scan_reads_for(JanusScan *scan, uint64 offset, ProcNumber reader)
{
	if (scan->type == JANUS_PARALLEL)
	{
		const uint32 nshares = Min(pg_atomic_read_u32(&scan->nshares), JANUS_SHARES);

		for (uint32 i = 0; i < nshares; i++)
			if (pg_atomic_read_u32(&scan->share[i].owner) == (uint32) reader)
				return offset >= pg_atomic_read_u64(&scan->share[i].pos) &&
					offset < pg_atomic_read_u64(&scan->share[i].end);
		return false;
	}
	return scan->owner == reader &&
		(scan->type == JANUS_BITMAP ||
		 offset - pg_atomic_read_u32(&scan->blocks_scanned) < JANUS_READ_AHEAD * JANUS_GROUP_BLOCKS);
}

/*
 * One scan of the table and one of its pages: false if it will not read it.  If not,
 * *left is how many blocks it reads before, at *speed, and *reading whether it is so
 * near that it may be reading it now.
 */
static bool
scan_wants(JanusScan *scan, BlockNumber block, uint64 *left, float *speed, bool *reading)
{
	const uint64 offset = scan_offset(scan, block);
	uint64		pos;

	*speed = scan_float(&scan->speed);
	*reading = false;
	if (scan->type == JANUS_BITMAP)
	{
		const uint32 group = JANUS_GROUP(block),
					cur = pg_atomic_read_u32(&scan->group),
					last = *(volatile const uint32 *) &scan->last_group,
					span = last - *(volatile const uint32 *) &scan->first_group + 1;

		/* without the lock, the entry may be filled again now */
		if (cur == JANUS_NO_GROUP || group < cur || group > last || span == 0)
			return false;
		/* as if its pages were spread evenly: no search in the list */
		*left = (uint64) (group - cur) * scan->bitmap_blocks / span;
		*reading = group == cur;
		return true;
	}
	if (scan->type == JANUS_SEQ)
	{
		pos = pg_atomic_read_u32(&scan->blocks_scanned);
		if (offset < pos)
			return false;
		/* it reports a group once it has left it */
		*left = offset - pos;
		*reading = *left < 2 * JANUS_GROUP_BLOCKS;
		return true;
	}

	/* taken by a participant that did not come to it yet, or by none */
	pos = pg_atomic_read_u64(&scan->allocated);
	if (offset < pos)
	{
		const uint32 nshares = Min(pg_atomic_read_u32(&scan->nshares), JANUS_SHARES);
		uint32		i;

		for (i = 0; i < nshares; i++)
		{
			pos = pg_atomic_read_u64(&scan->share[i].pos);
			if (offset >= pos && offset < pg_atomic_read_u64(&scan->share[i].end))
				break;
		}
		if (i == nshares)
			return false;
		*speed /= (float) nshares;
		*reading = offset - pos < JANUS_GROUP_BLOCKS;
	}
	*left = offset - pos;
	return true;
}

/* a time in nanoseconds; a scan that does not move never comes */
static inline uint64
scan_time(float t)
{
	return t < 9223372036854775808.0f ? (uint64) t : UINT64CONST(0x8000000000000000);
}

/* the scans of the list that want the block */
static JanusOutlook
scan_list_outlook(const JanusScanPlace *place, const RelFileLocator *rlocator,
				  BlockNumber block, ProcNumber reader)
{
	const int	nscans = JANUS_SCANS;
	JanusOutlook o = {false, false, JANUS_NOT_WANTED};

	/* without the lock, a list that changes may even turn into a circle */
	for (int i = place->first, seen = 0; i >= 0 && seen < nscans; i = scans->scan[i].next, seen++)
	{
		JanusScan  *scan = &scans->scan[i];
		uint64		left;
		float		speed;
		bool		reading;

		if (!RelFileLocatorEquals(scan->rlocator, *rlocator) || block >= scan->nblocks)
			continue;
		if (reader != JANUS_NO_READER && scan_reads_for(scan, scan_offset(scan, block), reader))
			continue;
		if (!scan_wants(scan, block, &left, &speed, &reading))
			continue;
		o.wanted = true;
		if (reading)
			o.reading = true;
		else
			o.next = Min(o.next, scan_time((float) left / speed));
	}
	return o;
}

/*
 * What the scans that run now want of a block of the table; what the reader itself
 * reads is not of interest.  It costs a step per scan of the tables of this place.
 */
JanusOutlook
janus_scan_outlook(const RelFileLocator *rlocator, uint32 slot, BlockNumber block,
				   ProcNumber reader)
{
	JanusScanPlace *place = &scans->place[slot].p;
	const uint32 version = pg_atomic_read_u32(&place->version);
	JanusOutlook o = {false, false, JANUS_NOT_WANTED};

	if (pg_atomic_read_u32(&place->nscans) == 0)
		return o;
	pg_read_barrier();
	if ((version & 1) == 0)
	{
		o = scan_list_outlook(place, rlocator, block, reader);
		pg_read_barrier();
		if (pg_atomic_read_u32(&place->version) == version)
			return o;
	}
	LWLockAcquire(&place->lock, LW_SHARED);
	o = scan_list_outlook(place, rlocator, block, reader);
	LWLockRelease(&place->lock);
	return o;
}

/* the places of tables with running scans, a bit each */
uint64
janus_scanned_places(void)
{
	return pg_atomic_read_u64(&scans->scanned);
}

/* the places where the last scan that started, running or not, has no bitmap */
uint64
janus_sequential_places(void)
{
	return ~pg_atomic_read_u64(&scans->by_bitmap);
}

/* how many scans started in this place */
uint32
janus_scan_starts(uint32 slot)
{
	return pg_atomic_read_u32(&scans->place[slot].p.nstarts);
}

/*
 * The running scans of a table, the newest one first, into list, that has room for
 * max.  If there are more, that many of them.  A scan may end meanwhile, and its entry
 * be of another one.
 */
static int
scan_list(JanusScanPlace *place, const RelFileLocator *rlocator, JanusScan **list, int max)
{
	const int	nscans = JANUS_SCANS;
	const uint32 version = pg_atomic_read_u32(&place->version);
	int			n = 0;

	for (int locked = version & 1; locked < 2; locked++)
	{
		if (locked)
			LWLockAcquire(&place->lock, LW_SHARED);
		pg_read_barrier();
		n = 0;
		for (int i = place->first, seen = 0; i >= 0 && seen < nscans && n < max;
			 i = scans->scan[i].next, seen++)
			if (RelFileLocatorEquals(scans->scan[i].rlocator, *rlocator))
				list[n++] = &scans->scan[i];
		pg_read_barrier();
		if (locked)
		{
			LWLockRelease(&place->lock);
			break;
		}
		if (pg_atomic_read_u32(&place->version) == version)
			break;
	}
	return n;
}

/* is there a running scan of the table? */
bool
janus_scan_runs(const RelFileLocator *rlocator, uint32 slot)
{
	JanusScan  *scan;

	return scan_list(&scans->place[slot].p, rlocator, &scan, 1) > 0;
}

/* does this process, or the one that it works for, read the table by a bitmap? */
bool
janus_scan_is_bitmap(const RelFileLocator *rlocator, uint32 slot)
{
	JanusScan  *list[JANUS_AND_SCANS];
	const int	n = scan_list(&scans->place[slot].p, rlocator, list, JANUS_AND_SCANS);
	const ProcNumber leader = scan_leader();

	for (int i = 0; i < n; i++)
		if (list[i]->type == JANUS_BITMAP && list[i]->leader == leader)
			return true;
	return false;
}

/*
 * The groups that all the scans of the table of this place passed.  False if there are
 * none since the last time, or if one of the scans is a loop: it will read them again.
 *
 * What the newest scan did not pass was not passed by all, so only that is searched: in
 * a table that is read in order, the words from *from to *to, and before *back.
 */
bool
janus_passed_begin(uint32 slot, JanusPassed *p)
{
	JanusScanPlace *place = &scans->place[slot].p;
	JanusScan  *newest;

	p->npassed = pg_atomic_read_u32(&place->npassed);
	if (pg_atomic_read_u32(&place->none_at) == p->npassed + 1)
		return false;
	p->slot = slot;
	p->rlocator = place->rlocator;
	p->shift = place->shift;
	p->nscans = scan_list(place, &p->rlocator, p->scan, JANUS_AND_SCANS);
	if (p->nscans == 0 || p->nscans == JANUS_AND_SCANS)
		return false;
	p->from = p->back = p->bits = 0;
	p->to = 0;
	for (int i = 0; i < p->nscans; i++)
	{
		if (p->scan[i]->again || p->scan[i]->shift != p->shift)
			return false;
		p->to = Max(p->to, Min(p->scan[i]->words, JANUS_PASSED_WORDS));
	}
	newest = p->scan[0];
	if (newest->type != JANUS_BITMAP)
	{
		const uint64 blocks = UINT64CONST(64) << (JANUS_GROUP_SHIFT + p->shift),	/* of a word */
					done = newest->type == JANUS_PARALLEL ?
			pg_atomic_read_u64(&newest->allocated) : pg_atomic_read_u32(&newest->blocks_scanned),
					end = newest->start_block + done;

		if (done < newest->nblocks)
		{
			p->from = newest->start_block / blocks;
			if (end > newest->nblocks)
				p->back = Min((uint32) ((end - newest->nblocks) / blocks) + 1, p->from);
			else
				p->to = Min(p->to, (uint32) (end / blocks) + 1);
		}
	}
	p->word = p->to;
	return true;
}

/* the next one, from the last word to the first, or false */
bool
janus_passed_next(JanusPassed *p, uint32 *bit)
{
	while (p->bits == 0)
	{
		if (p->word <= p->from)
		{
			/* the part after the end of the table */
			if (p->back == 0)
				return false;
			p->word = p->back;
			p->from = p->back = 0;
		}
		p->word--;
		p->bits = pg_atomic_read_u64(&scans->place[p->slot].p.present[p->word]);
		for (int i = 0; i < p->nscans && p->bits != 0; i++)
			if (p->word < p->scan[i]->words)
				p->bits &= pg_atomic_read_u64(&p->scan[i]->passed[p->word]);
	}
	*bit = pg_leftmost_one_pos64(p->bits);
	p->bits &= ~(UINT64CONST(1) << *bit);
	*bit += p->word * 64;
	return true;
}

/* none of them had pages to leave: not again until a scan passes one more */
void
janus_passed_end(const JanusPassed *p)
{
	pg_atomic_write_u32(&scans->place[p->slot].p.none_at, p->npassed + 1);
}

/* no page of these groups is worth a look */
void
janus_present_clear(const JanusPassed *p, uint32 bit)
{
	(void) scan_set_bit(scans->place[p->slot].p.present, bit, false);
}

/* the group of this block has a page */
void
janus_present_set(uint32 slot, const RelFileLocator *rlocator, BlockNumber block)
{
	JanusScanPlace *place = &scans->place[slot].p;

	if (RelFileLocatorEquals(place->rlocator, *rlocator))
		(void) scan_set_bit(place->present, JANUS_GROUP(block) >> place->shift, true);
}

/* the group leaves; if its bit stands for others too, it is still worth a look */
void
janus_group_taken(uint32 slot, const RelFileLocator *rlocator, uint32 group)
{
	JanusScanPlace *place = &scans->place[slot].p;

	if (place->shift == 0 && RelFileLocatorEquals(place->rlocator, *rlocator))
		(void) scan_set_bit(place->present, group, false);
}
