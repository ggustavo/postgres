/*-------------------------------------------------------------------------
 *
 * janus.h
 *	  JANUS, the buffer replacement policy: interface with the buffer manager
 *	  (janus.c) and with the table scans (janus_scan.c).
 *
 * The page that leaves is the one that is used again least often for the time that it
 * waits, going by what happened to the pages like it; and by the running table scans, of
 * which it is known what they still have to read and what all of them passed.
 *
 * src/include/storage/janus.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef JANUS_H
#define JANUS_H

#include "port/atomics.h"
#include "storage/block.h"
#include "storage/procnumber.h"
#include "storage/relfilelocator.h"
#include "utils/relcache.h"

struct BufferDesc;
struct buftag;

/*-------------------------------------------------------------------------
 * The buffer manager (janus.c).  Only for shared buffers.
 *-------------------------------------------------------------------------
 */

/*
 * The page of each buffer, or JANUS_NO_PAGE if it does not compete with the others: it
 * only passes by the ring of a strategy, or there is no page.
 */
extern PGDLLIMPORT pg_atomic_uint32 *JanusPages;

#define JANUS_NO_PAGE	PG_UINT32_MAX

static inline bool
janus_competes(int buf_id)
{
	return pg_atomic_read_u32(&JanusPages[buf_id]) != JANUS_NO_PAGE;
}

/* a page was found in the pool, and is pinned, with the strategy of this IOContext */
extern void janus_on_hit(struct BufferDesc *buf, int io_context);

/*
 * A page is about to be read, with the strategy of this IOContext.  Returns false if
 * the page is to compete with the others, so that its buffer must not come from the
 * ring of the strategy.  No lock may be held.
 */
extern bool janus_before_load(const struct buftag *tag, int io_context);

/*
 * A page is about to be added to the relation of this tag; its block does not matter.
 * That of a bulk load stays in the ring of its strategy.
 */
extern void janus_before_extend(const struct buftag *tag, int io_context);

/*
 * The buffer, pinned by the caller, got the page of the last janus_before_load() or
 * janus_before_extend().  No lock may be held.
 */
extern void janus_on_new_page(struct BufferDesc *buf);

/*
 * The page leaves the buffer.  The first one is called with the buffer header locked,
 * before the tag is cleared, and gives what was known of the page.  The second one
 * remembers it, without any lock; not for a page that does not exist any more.
 */
extern uint32 janus_on_remove(struct BufferDesc *buf);
extern void janus_on_evicted(const struct buftag *tag, uint32 page);

/* a buffer has no page any more, nor pin: it is the next one to be used */
extern void janus_empty_push(int buf_id);

/*
 * The next victim, pinned but not tracked yet, or NULL if all the pages that were
 * compared are in use.
 */
extern struct BufferDesc *janus_get_victim(uint64 *buf_state);

/*
 * For the background writer.  It is waked up when the victims come near to what it has
 * looked at, if it said that it sleeps.  janus_next_dirty() gives the buffers of up to
 * JANUS_CLEAN dirty pages that will leave, the next one first; none if it is far ahead.
 */
#define JANUS_CLEAN		32

extern void janus_cleaner_sleeps(bool sleeps);
extern bool janus_cleaner_needed(void);
extern int	janus_next_dirty_start(int *ids, uint64 *cleaned_to);
extern void janus_cleaner_done(uint64 cleaned_to, int n_dirty);
extern int	janus_next_dirty(int *ids);

/*-------------------------------------------------------------------------
 * The table scans (janus_scan.c)
 *-------------------------------------------------------------------------
 */

/* they tell their position each time that they come to another group of blocks */
#define JANUS_GROUP_SHIFT	7
#define JANUS_GROUP(block)	((block) >> JANUS_GROUP_SHIFT)
#define JANUS_GROUP_WORDS	2		/* of 64 bits, with a bit per block */

/* the tables are told apart by a place in a small table; two may share it */
#define JANUS_TABLES		64

struct JanusScan;

typedef struct JanusBitmapGroup
{
	uint32		group;
	uint32		nblocks;
} JanusBitmapGroup;

/* what a scan descriptor keeps; scan is NULL if it is not followed */
typedef struct JanusLocalScan
{
	struct JanusScan *scan;
	uint64		id;				/* of this use of the shared entry */
	struct ResourceOwnerData *owner;
	uint64		last_time;
	BlockNumber last_pos;
	/* the groups of a bitmap, and the current one */
	JanusBitmapGroup *groups;
	int			ngroups;
	int			cur;
	bool		ended;			/* once: if it starts again, it is a loop */
} JanusLocalScan;

struct ParallelBlockTableScanDescData;
struct ParallelBlockTableScanWorkerData;
struct TIDBitmap;
struct dsa_area;

extern void janus_scan_begin(Relation rel, BlockNumber startblock,
							 BlockNumber nblocks, JanusLocalScan *local);
extern void janus_scan_begin_parallel(Relation rel,
									  struct ParallelBlockTableScanDescData *pbscan,
									  JanusLocalScan *local);
extern void janus_scan_begin_bitmap(Relation rel, struct TIDBitmap *tbm,
									struct dsa_area *dsa, bool parallel,
									JanusLocalScan *local);
extern void janus_scan_end(JanusLocalScan *local);

extern void janus_scan_moved(JanusLocalScan *local, BlockNumber block);
extern void janus_scan_moved_bitmap(JanusLocalScan *local, BlockNumber block);
extern void janus_scan_share_taken(struct ParallelBlockTableScanDescData *pbscan,
								   struct ParallelBlockTableScanWorkerData *worker,
								   uint64 first, uint64 end);
extern void janus_scan_share_moved(struct ParallelBlockTableScanDescData *pbscan,
								   struct ParallelBlockTableScanWorkerData *worker,
								   BlockNumber block);

/* the scan read this block; it says so once per group */
static inline void
janus_scan_at(JanusLocalScan *local, BlockNumber block)
{
	if (local->scan != NULL && JANUS_GROUP(block) != JANUS_GROUP(local->last_pos))
	{
		if (local->groups != NULL)
			janus_scan_moved_bitmap(local, block);
		else
			janus_scan_moved(local, block);
	}
}

/* what the running scans of a table want of one of its pages */
typedef struct JanusOutlook
{
	bool		reading;		/* one is near the page now */
	bool		wanted;			/* or is still to come */
	uint64		next;			/* ns until the first one still to come, not near */
} JanusOutlook;

#define JANUS_NOT_WANTED	PG_UINT64_MAX
#define JANUS_NO_READER		INVALID_PROC_NUMBER

/* without the scan by which this process reads the page now, if there is a reader */
extern JanusOutlook janus_scan_outlook(const RelFileLocator *rlocator, uint32 place,
									   BlockNumber block, ProcNumber reader);

extern uint64 janus_scanned_places(void);
extern uint64 janus_sequential_places(void);
extern uint32 janus_scan_starts(uint32 place);
extern bool janus_scan_runs(const RelFileLocator *rlocator, uint32 place);
extern bool janus_scan_is_bitmap(const RelFileLocator *rlocator, uint32 place);

/* the AND of the bitmaps of the scans of a table: a bit for 2^shift groups */
#define JANUS_AND_SCANS		128		/* so many of them, less one */

typedef struct JanusPassed
{
	uint32		slot,			/* the place, */
				shift;
	RelFileLocator rlocator;	/* and its table */
	uint32		npassed;
	uint32		from,			/* words still to look at: [from, word), */
				to,
				back,			/* and then [0, back) */
				word;
	uint64		bits;			/* and what is left of the last one */
	int			nscans;
	struct JanusScan *scan[JANUS_AND_SCANS];
} JanusPassed;

extern bool janus_passed_begin(uint32 place, JanusPassed *p);
extern bool janus_passed_next(JanusPassed *p, uint32 *bit);
extern void janus_passed_end(const JanusPassed *p);

/* the groups with pages that are worth a look, in the table of a place */
extern void janus_present_clear(const JanusPassed *p, uint32 bit);
extern void janus_present_set(uint32 place, const RelFileLocator *rlocator, BlockNumber block);
extern void janus_group_taken(uint32 place, const RelFileLocator *rlocator, uint32 group);

/* the place of a table */
extern uint32 janus_table_place(RelFileNumber relnumber);

/* a clock in nanoseconds, the same for all the processes */
extern uint64 janus_clock_ns(void);

/* observe real read I/O cost per block for adaptive sequential vs random ratio */
extern void janus_on_read_io(int io_context, uint64 ns, uint32 blocks);

#endif							/* JANUS_H */
