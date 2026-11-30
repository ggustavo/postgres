/*-------------------------------------------------------------------------
 *
 * heapam_indexscan.c
 *	  heap table plain index scan and index-only scan code
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/access/heap/heapam_indexscan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/relscan.h"
#include "storage/bufmgr.h"
#include "storage/predicate.h"

/* GUC parameters for B-Tree index scan AIO ReadStream prefetch (EXP-03) */
bool		index_scan_read_stream_prefetch = false;
int			index_scan_prefetch_min_blocks = 2;


/* ------------------------------------------------------------------------
 * Index Scan Callbacks for heap AM
 * ------------------------------------------------------------------------
 */

static BlockNumber
heapam_index_read_stream_cb(ReadStream *stream,
							void *callback_private_data,
							void *per_buffer_data)
{
	IndexFetchHeapData *hscan = (IndexFetchHeapData *) callback_private_data;
	BlockNumber blkno;

	while (_bt_peek_next_heap_block(hscan->xs_iscan,
									hscan->xs_stream_dir,
									&hscan->xs_peek_index,
									&blkno))
	{
		if (blkno != hscan->xs_last_queued_blk)
		{
			hscan->xs_last_queued_blk = blkno;
			hscan->xs_stream_pending++;
			return blkno;
		}
	}

	/* End of current leaf page: pause while preserving adaptive readahead_distance */
	hscan->xs_stream_paused = true;
	return read_stream_pause(stream);
}

void
heapam_index_fetch_prepare_prefetch(IndexFetchTableData *scan,
									struct IndexScanDescData *iscan,
									ScanDirection dir)
{
	IndexFetchHeapData *hscan = (IndexFetchHeapData *) scan;
	uint64		pos_gen;
	int			item_index;

	if (unlikely(!index_scan_read_stream_prefetch))
	{
		/* Handle GUC disabled mid-cursor */
		if (unlikely(hscan->xs_stream_active || hscan->xs_stream_pending > 0))
			heapam_index_fetch_reset(scan);
		return;
	}

	if (unlikely(!ScanDirectionIsForward(dir) && !ScanDirectionIsBackward(dir)))
	{
		if (hscan->xs_stream_active || hscan->xs_stream_pending > 0)
			heapam_index_fetch_reset(scan);
		return;
	}

	if (!_bt_get_currpos_state(iscan, &pos_gen, &item_index))
	{
		if (hscan->xs_stream_active || hscan->xs_stream_pending > 0)
			heapam_index_fetch_reset(scan);
		return;
	}

	/* Fast path: same leaf page (same generation) and same scan direction */
	if (hscan->xs_stream_active &&
		hscan->xs_stream_pos_gen == pos_gen &&
		hscan->xs_stream_dir == dir)
		return;

	/*
	 * Leaf page transition or direction change:
	 * - If the stream was active and not paused, or still has unconsumed
	 *   pending buffers (even after read_stream_pause()), drain it with
	 *   read_stream_reset().
	 * - If it was paused with xs_stream_pending == 0 (clean end of prior leaf
	 *   page), preserve the adaptive readahead distance and call
	 *   read_stream_resume() below if the new page meets min_blocks.
	 */
	if (hscan->xs_read_stream != NULL &&
		((hscan->xs_stream_active && !hscan->xs_stream_paused) ||
		 hscan->xs_stream_pending > 0))
	{
		read_stream_reset(hscan->xs_read_stream);
		hscan->xs_stream_active = false;
		hscan->xs_stream_paused = false;
		hscan->xs_stream_pending = 0;
	}

	/* Check whether the new leaf page justifies look-ahead (>= min_blocks) */
	if (!_bt_currpos_has_min_blocks(iscan, dir, item_index,
									hscan->xs_blk,
									index_scan_prefetch_min_blocks))
	{
		hscan->xs_stream_active = false;
		return;
	}

	hscan->xs_iscan = iscan;
	hscan->xs_stream_dir = dir;
	hscan->xs_stream_pos_gen = pos_gen;
	hscan->xs_peek_index = item_index;
	hscan->xs_last_queued_blk = hscan->xs_blk;
	hscan->xs_stream_active = true;

	if (hscan->xs_read_stream == NULL)
	{
		MemoryContext oldcontext = MemoryContextSwitchTo(hscan->xs_mcxt);

		hscan->xs_read_stream =
			read_stream_begin_relation(READ_STREAM_DEFAULT |
									   READ_STREAM_USE_BATCHING,
									   NULL,
									   hscan->xs_base.rel,
									   MAIN_FORKNUM,
									   heapam_index_read_stream_cb,
									   hscan,
									   0);
		MemoryContextSwitchTo(oldcontext);
	}
	else if (hscan->xs_stream_paused)
	{
		hscan->xs_stream_paused = false;
		read_stream_resume(hscan->xs_read_stream);
	}
}

IndexFetchTableData *
heapam_index_fetch_begin(Relation rel, uint32 flags)
{
	IndexFetchHeapData *hscan = palloc0_object(IndexFetchHeapData);

	hscan->xs_base.rel = rel;
	hscan->xs_base.flags = flags;
	hscan->xs_cbuf = InvalidBuffer;
	hscan->xs_blk = InvalidBlockNumber;
	hscan->xs_vmbuffer = InvalidBuffer;
	hscan->xs_mcxt = CurrentMemoryContext;

	return &hscan->xs_base;
}

void
heapam_index_fetch_reset(IndexFetchTableData *scan)
{
	IndexFetchHeapData *hscan = (IndexFetchHeapData *) scan;

	/*
	 * Reset any active/paused/pending read stream, while deliberately keeping
	 * pins held in xs_cbuf and xs_vmbuffer (saves cycles during tight nested
	 * loop joins across rescans).
	 */
	if (hscan->xs_read_stream != NULL &&
		(hscan->xs_stream_active || hscan->xs_stream_paused ||
		 hscan->xs_stream_pending > 0))
	{
		read_stream_reset(hscan->xs_read_stream);
		hscan->xs_stream_active = false;
		hscan->xs_stream_paused = false;
		hscan->xs_stream_pending = 0;
		hscan->xs_iscan = NULL;
	}
}

void
heapam_index_fetch_end(IndexFetchTableData *scan)
{
	IndexFetchHeapData *hscan = (IndexFetchHeapData *) scan;

	if (hscan->xs_read_stream != NULL)
	{
		read_stream_end(hscan->xs_read_stream);
		hscan->xs_read_stream = NULL;
		hscan->xs_stream_active = false;
		hscan->xs_stream_paused = false;
		hscan->xs_stream_pending = 0;
	}

	/* drop pin if there's a pinned heap page */
	if (BufferIsValid(hscan->xs_cbuf))
		ReleaseBuffer(hscan->xs_cbuf);

	/* drop pin if there's a pinned visibility map page */
	if (BufferIsValid(hscan->xs_vmbuffer))
		ReleaseBuffer(hscan->xs_vmbuffer);

	pfree(hscan);
}

/*
 *	heap_hot_search_buffer	- search HOT chain for tuple satisfying snapshot
 *
 * On entry, *tid is the TID of a tuple (either a simple tuple, or the root
 * of a HOT chain), and buffer is the buffer holding this tuple.  We search
 * for the first chain member satisfying the given snapshot.  If one is
 * found, we update *tid to reference that tuple's offset number, and
 * return true.  If no match, return false without modifying *tid.
 *
 * heapTuple is a caller-supplied buffer.  When a match is found, we return
 * the tuple here, in addition to updating *tid.  If no match is found, the
 * contents of this buffer on return are undefined.
 *
 * If all_dead is not NULL, we check non-visible tuples to see if they are
 * globally dead; *all_dead is set true if all members of the HOT chain
 * are vacuumable, false if not.
 *
 * Unlike heap_fetch, the caller must already have pin and (at least) share
 * lock on the buffer; it is still pinned/locked at exit.
 */
bool
heap_hot_search_buffer(ItemPointer tid, Relation relation, Buffer buffer,
					   Snapshot snapshot, HeapTuple heapTuple,
					   bool *all_dead, bool first_call)
{
	Page		page = BufferGetPage(buffer);
	TransactionId prev_xmax = InvalidTransactionId;
	BlockNumber blkno;
	OffsetNumber offnum;
	bool		at_chain_start;
	bool		valid;
	bool		skip;
	GlobalVisState *vistest = NULL;

	/* If this is not the first call, previous call returned a (live!) tuple */
	if (all_dead)
		*all_dead = first_call;

	blkno = ItemPointerGetBlockNumber(tid);
	offnum = ItemPointerGetOffsetNumber(tid);
	at_chain_start = first_call;
	skip = !first_call;

	/* XXX: we should assert that a snapshot is pushed or registered */
	Assert(TransactionIdIsValid(RecentXmin));
	Assert(BufferGetBlockNumber(buffer) == blkno);

	/* Scan through possible multiple members of HOT-chain */
	for (;;)
	{
		ItemId		lp;

		/* check for bogus TID */
		if (offnum < FirstOffsetNumber || offnum > PageGetMaxOffsetNumber(page))
			break;

		lp = PageGetItemId(page, offnum);

		/* check for unused, dead, or redirected items */
		if (!ItemIdIsNormal(lp))
		{
			/* We should only see a redirect at start of chain */
			if (ItemIdIsRedirected(lp) && at_chain_start)
			{
				/* Follow the redirect */
				offnum = ItemIdGetRedirect(lp);
				at_chain_start = false;
				continue;
			}
			/* else must be end of chain */
			break;
		}

		/*
		 * Update heapTuple to point to the element of the HOT chain we're
		 * currently investigating. Having t_self set correctly is important
		 * because the SSI checks and the *Satisfies routine for historical
		 * MVCC snapshots need the correct tid to decide about the visibility.
		 */
		heapTuple->t_data = (HeapTupleHeader) PageGetItem(page, lp);
		heapTuple->t_len = ItemIdGetLength(lp);
		heapTuple->t_tableOid = RelationGetRelid(relation);
		ItemPointerSet(&heapTuple->t_self, blkno, offnum);

		/*
		 * Shouldn't see a HEAP_ONLY tuple at chain start.
		 */
		if (at_chain_start && HeapTupleIsHeapOnly(heapTuple))
			break;

		/*
		 * The xmin should match the previous xmax value, else chain is
		 * broken.
		 */
		if (TransactionIdIsValid(prev_xmax) &&
			!TransactionIdEquals(prev_xmax,
								 HeapTupleHeaderGetXmin(heapTuple->t_data)))
			break;

		/*
		 * When first_call is true (and thus, skip is initially false) we'll
		 * return the first tuple we find.  But on later passes, heapTuple
		 * will initially be pointing to the tuple we returned last time.
		 * Returning it again would be incorrect (and would loop forever), so
		 * we skip it and return the next match we find.
		 */
		if (!skip)
		{
			/* If it's visible per the snapshot, we must return it */
			valid = HeapTupleSatisfiesVisibility(heapTuple, snapshot, buffer);
			HeapCheckForSerializableConflictOut(valid, relation, heapTuple,
												buffer, snapshot);

			if (valid)
			{
				ItemPointerSetOffsetNumber(tid, offnum);
				PredicateLockTID(relation, &heapTuple->t_self, snapshot,
								 HeapTupleHeaderGetXmin(heapTuple->t_data));
				if (all_dead)
					*all_dead = false;
				return true;
			}
		}
		skip = false;

		/*
		 * If we can't see it, maybe no one else can either.  At caller
		 * request, check whether all chain members are dead to all
		 * transactions.
		 *
		 * Note: if you change the criterion here for what is "dead", fix the
		 * planner's get_actual_variable_range() function to match.
		 */
		if (all_dead && *all_dead)
		{
			if (!vistest)
				vistest = GlobalVisTestFor(relation);

			if (!HeapTupleIsSurelyDead(heapTuple, vistest))
				*all_dead = false;
		}

		/*
		 * Check to see if HOT chain continues past this tuple; if so fetch
		 * the next offnum and loop around.
		 */
		if (HeapTupleIsHotUpdated(heapTuple))
		{
			Assert(ItemPointerGetBlockNumber(&heapTuple->t_data->t_ctid) ==
				   blkno);
			offnum = ItemPointerGetOffsetNumber(&heapTuple->t_data->t_ctid);
			at_chain_start = false;
			prev_xmax = HeapTupleHeaderGetUpdateXid(heapTuple->t_data);
		}
		else
			break;				/* end of chain */

	}

	return false;
}

bool
heapam_index_fetch_tuple(struct IndexFetchTableData *scan,
						 ItemPointer tid,
						 Snapshot snapshot,
						 TupleTableSlot *slot,
						 bool *heap_continue, bool *all_dead)
{
	IndexFetchHeapData *hscan = (IndexFetchHeapData *) scan;
	BufferHeapTupleTableSlot *bslot = (BufferHeapTupleTableSlot *) slot;
	bool		got_heap_tuple;

	Assert(TTS_IS_BUFFERTUPLE(slot));

	/* We can skip the buffer-switching logic if we're on the same page. */
	if (hscan->xs_blk != ItemPointerGetBlockNumber(tid))
	{
		Assert(!*heap_continue);

		/* Remember this buffer's block number for next time */
		hscan->xs_blk = ItemPointerGetBlockNumber(tid);

		if (BufferIsValid(hscan->xs_cbuf))
			ReleaseBuffer(hscan->xs_cbuf);

		if (hscan->xs_stream_active)
		{
			hscan->xs_cbuf = read_stream_next_buffer(hscan->xs_read_stream, NULL);
			Assert(BufferIsValid(hscan->xs_cbuf));
			Assert(hscan->xs_stream_pending > 0);
			hscan->xs_stream_pending--;
		}
		else
			hscan->xs_cbuf = ReadBuffer(hscan->xs_base.rel, hscan->xs_blk);

		/*
		 * Prune page when it is pinned for the first time
		 */
		heap_page_prune_opt(hscan->xs_base.rel, hscan->xs_cbuf,
							&hscan->xs_vmbuffer,
							hscan->xs_base.flags & SO_HINT_REL_READ_ONLY);
	}

	Assert(BufferGetBlockNumber(hscan->xs_cbuf) == hscan->xs_blk);
	Assert(hscan->xs_blk == ItemPointerGetBlockNumber(tid));

	/* Obtain share-lock on the buffer so we can examine visibility */
	LockBuffer(hscan->xs_cbuf, BUFFER_LOCK_SHARE);
	got_heap_tuple = heap_hot_search_buffer(tid,
											hscan->xs_base.rel,
											hscan->xs_cbuf,
											snapshot,
											&bslot->base.tupdata,
											all_dead,
											!*heap_continue);
	bslot->base.tupdata.t_self = *tid;
	LockBuffer(hscan->xs_cbuf, BUFFER_LOCK_UNLOCK);

	if (got_heap_tuple)
	{
		/*
		 * Only in a non-MVCC snapshot can more than one member of the HOT
		 * chain be visible.
		 */
		*heap_continue = !IsMVCCLikeSnapshot(snapshot);

		slot->tts_tableOid = RelationGetRelid(scan->rel);
		ExecStoreBufferHeapTuple(&bslot->base.tupdata, slot, hscan->xs_cbuf);
	}
	else
	{
		/* We've reached the end of the HOT chain. */
		*heap_continue = false;
	}

	return got_heap_tuple;
}
