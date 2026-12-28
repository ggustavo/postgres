/*-------------------------------------------------------------------------
 *
 * janus.h
 *	  JANUS, the buffer replacement policy: interface with the buffer manager
 *	  (janus.c) and with the table scans (janus_scan.c).
 *
 * All the pages compete for the buffers by one measure: the most uses per unit
 * of time that a buffer can expect from its page.  It is learned, per table, from
 * the ages at which pages are used again, and what the running table scans still
 * have to read is known.  The victim is the page worth the least among a bounded
 * number of them.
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
 * What is known of the page of each buffer, 0 if it does not compete with the
 * others: it only passes by the ring of a strategy, or there is no page.
 */
extern PGDLLIMPORT pg_atomic_uint64 *JanusWords;

static inline bool
janus_competes(int buf_id)
{
	return pg_atomic_read_u64(&JanusWords[buf_id]) != 0;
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
extern uint64 janus_on_remove(struct BufferDesc *buf);
extern void janus_on_evicted(int buf_id, const struct buftag *tag, uint64 word);

/* a buffer has no page any more, nor pin: it is the next one to be used */
extern void janus_empty_push(int buf_id);

/*
 * The next victim, pinned but not tracked yet, or NULL if all the pages that were
 * compared are in use.  janus_victim_taken() has to follow, once the victim is clean,
 * for any that does not come from a ring.
 */
extern struct BufferDesc *janus_get_victim(uint64 *buf_state);
extern void janus_victim_taken(void);

/*
 * For the background writer.  It is waked up when many of the next victims are dirty,
 * if it said that it sleeps.  janus_next_dirty() gives the buffers of up to JANUS_CLEAN
 * of them, the next one to leave first, or none if there is not enough to write.
 */
#define JANUS_CLEAN		4

extern void janus_cleaner_sleeps(bool sleeps);
extern int	janus_next_dirty(int *ids);

/*-------------------------------------------------------------------------
 * The table scans (janus_scan.c)
 *-------------------------------------------------------------------------
 */

/* they tell their position each time that they come to another group of blocks */
#define JANUS_GROUP_SHIFT	7
#define JANUS_GROUP(block)	((block) >> JANUS_GROUP_SHIFT)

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
	bool		reading;		/* one is near the page now; no other one matters */
	bool		wanted;			/* or is still to come */
	uint64		next;			/* ns until the first one still to come */
} JanusOutlook;

#define JANUS_NOT_WANTED	PG_UINT64_MAX
#define JANUS_NO_READER		INVALID_PROC_NUMBER

/* without the scan by which this process reads the page now, if there is a reader */
extern JanusOutlook janus_scan_outlook(const RelFileLocator *rlocator, uint32 place,
									   BlockNumber block, ProcNumber reader);

/* the place of a table */
extern uint32 janus_table_place(RelFileNumber relnumber);

/* a clock in nanoseconds, the same for all the processes */
extern uint64 janus_clock_ns(void);

#endif							/* JANUS_H */
