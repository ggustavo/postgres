/*-------------------------------------------------------------------------
 *
 * janus_scan.c
 *	  JANUS: what the running table scans still have to read.
 *
 * A sequential, parallel or bitmap scan of a table that does not fit well in the
 * pool (the limit above which heapam.c gives it a ring) says where it starts, and
 * its position each time that it comes to another group of blocks.  From these few
 * numbers janus_scan_outlook() computes which scans still have to read a page, and
 * when the first of them will come to it.  Nothing is kept per page or per group.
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
	ProcNumber	owner;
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
} JanusScan;

#define JANUS_NO_GROUP		PG_UINT32_MAX

typedef struct JanusScanPlace
{
	LWLock		lock;			/* to change the list */
	pg_atomic_uint32 version;	/* odd while it changes */
	int			first;			/* scan, or -1 */
	pg_atomic_uint32 nscans;	/* read without the lock: there are none, most times */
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
	}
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
	}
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
	pg_atomic_fetch_sub_u32(&place->nscans, 1);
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

/* the others see it from now on */
static void
scan_add(JanusScan *scan, JanusLocalScan *local)
{
	JanusScanPlace *place = &scans->place[scan->place].p;

	LWLockAcquire(&place->lock, LW_EXCLUSIVE);
	scan_list_changes(place);
	scan->next = place->first;
	place->first = scan - scans->scan;
	pg_atomic_fetch_add_u32(&place->nscans, 1);
	scan_list_changed(place);
	LWLockRelease(&place->lock);

	ResourceOwnerRemember(CurrentResourceOwner, PointerGetDatum(scan), &janus_scan_resowner_desc);
	local->scan = scan;
	local->id = pg_atomic_read_u64(&scan->id);
	local->owner = CurrentResourceOwner;
	local->last_time = janus_clock_ns();
	local->last_pos = scan->start_block;
	local->groups = NULL;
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
		scan_add(scan, local);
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
	scan_add(scan, local);
	local->groups = groups;
	local->ngroups = n;
	local->cur = 0;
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
	if (local->scan->type != JANUS_SEQ || !scan_is_live(local))
		return;
	/* at the end of the table it goes on from its first block */
	scan_advance(local, block, block > local->last_pos ? block - local->last_pos :
				 block + local->scan->nblocks - local->last_pos);
}

/* and a bitmap scan */
void
janus_scan_moved_bitmap(JanusLocalScan *local, BlockNumber block)
{
	const uint32 group = JANUS_GROUP(block);
	uint32		blocks = 0;

	/* it did not leave its first group yet */
	if (group == local->groups[0].group || !scan_is_live(local))
		return;
	while (local->cur < local->ngroups && group > local->groups[local->cur].group)
		blocks += local->groups[local->cur++].nblocks;
	scan_advance(local, block, blocks);
	pg_atomic_write_u32(&local->scan->group, local->cur < local->ngroups ?
						local->groups[local->cur].group : JANUS_NO_GROUP);
}

/* the block's place in the order of the scan, which may start in the middle */
static inline uint64
scan_offset(const JanusScan *scan, BlockNumber block)
{
	return block >= scan->start_block ? block - scan->start_block :
		(uint64) block + scan->nblocks - scan->start_block;
}

/* a participant of a parallel scan took the blocks from first to end - 1 */
void
janus_scan_share_taken(ParallelBlockTableScanDesc pbscan, ParallelBlockTableScanWorker worker,
					   uint64 first, uint64 end)
{
	JanusScan  *scan = pbscan->janus_scan;
	uint64		allocated;
	JanusShare *share;

	if (pg_atomic_read_u64(&scan->id) != pbscan->janus_scan_id)
		return;
	allocated = pg_atomic_read_u64(&scan->allocated);
	while (end > allocated &&
		   !pg_atomic_compare_exchange_u64(&scan->allocated, &allocated, end))
		;
	if (worker->janus_share == 0)
	{
		worker->janus_share = pg_atomic_add_fetch_u32(&scan->nshares, 1);
		worker->janus_last_block = InvalidBlockNumber;
	}
	/* what one participant too many reads counts as read already */
	if (worker->janus_share > JANUS_SHARES)
		return;
	share = &scan->share[worker->janus_share - 1];
	pg_atomic_write_u32(&share->owner, (uint32) MyProcNumber);
	pg_atomic_write_u64(&share->pos, first);
	pg_atomic_write_u64(&share->end, end);
}

/* and now it reads this block; called once per group, or when it is not the next one */
void
janus_scan_share_moved(ParallelBlockTableScanDesc pbscan, ParallelBlockTableScanWorker worker,
					   BlockNumber block)
{
	JanusScan  *scan = pbscan->janus_scan;

	if (worker->janus_share == 0 || worker->janus_share > JANUS_SHARES ||
		pg_atomic_read_u64(&scan->id) != pbscan->janus_scan_id)
		return;
	pg_atomic_write_u64(&scan->share[worker->janus_share - 1].pos, scan_offset(scan, block));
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

		if (!RelFileLocatorEquals(scan->rlocator, *rlocator) || block >= scan->nblocks)
			continue;
		if (reader != JANUS_NO_READER && scan_reads_for(scan, scan_offset(scan, block), reader))
			continue;
		if (!scan_wants(scan, block, &left, &speed, &o.reading))
			continue;
		o.wanted = true;
		if (o.reading)
			break;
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
