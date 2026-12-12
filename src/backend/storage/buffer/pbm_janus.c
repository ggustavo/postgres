/*-------------------------------------------------------------------------
 *
 * pbm_janus.c
 *	  EXP-20 JANUS: the buffer pool in two regions.
 *
 * With pbm_janus on (and pbm_enabled), every page belongs to one of two
 * regions, according to the kind of access that brought it in:
 *
 *	S (scan):  its block group had a registered sequential or bitmap scan.
 *	P (point): everything else.
 *
 * janus_is_s[NBuffers] holds the region.  It is written when a page is loaded
 * (pin and mapping partition lock held), when a page is demoted from S to P
 * (pin held, under meta->slock) and when a page leaves the pool (buffer header
 * lock held, no other pin).  It is read without any lock: a stale value only
 * means one choice in the wrong region.
 *
 * Nothing here is allocated or called with pbm_janus off.
 *
 * src/backend/storage/buffer/pbm_janus.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "storage/bufmgr.h"
#include "storage/pbm_internal.h"
#include "storage/shmem.h"
#include "utils/hsearch.h"

uint8	   *janus_is_s = NULL;

void
pbm_janus_shmem_request(void)
{
	ShmemRequestStruct(.name = "PBM JANUS Regions",
					   .size = (Size) NBuffers,
					   .alignment = PG_CACHE_LINE_SIZE,
					   .ptr = (void **) &janus_is_s);
}

void
pbm_janus_shmem_init(void)
{
	memset(janus_is_s, 0, NBuffers);
}

/*
 * The region of a page that was just loaded: S if its block group has a
 * registered scan.  A new block of the relation (extension) is not part of any
 * scan, so it goes to P.
 */
void
pbm_janus_on_load(BufferDesc *buf, PbmBlockGroup *group, bool is_extend)
{
	Assert(janus_is_s[buf->buf_id] == 0);

	if (!is_extend && group != &pbm->overflow_group &&
		pg_atomic_read_u32(&group->nscans) > 0)
	{
		janus_is_s[buf->buf_id] = 1;
		pg_atomic_fetch_add_u32(&pbm->janus_s_count, 1);
	}
}

/*
 * Demotion: a hit on a page of S whose block group no scan wants any more (an
 * index scan reading it, for instance) moves it to P.
 */
void
pbm_janus_on_hit(BufferDesc *buf)
{
	PbmBufferMeta *meta;
	PbmBlockGroup *group;
	bool		demoted = false;

	if (!janus_is_s[buf->buf_id] || !pbm_janus_demote)
		return;

	meta = pbm_buffer_meta(buf);
	group = meta->bg;			/* stable: the caller holds a pin */
	if (group == NULL || group == &pbm->overflow_group ||
		pg_atomic_read_u32(&group->nscans) != 0)
		return;

	SpinLockAcquire(&meta->slock);
	if (janus_is_s[buf->buf_id])
	{
		janus_is_s[buf->buf_id] = 0;
		demoted = true;
	}
	SpinLockRelease(&meta->slock);

	if (demoted)
	{
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
		pg_atomic_fetch_add_u64(&pbm->janus_demotions, 1);
	}
}

/* The page leaves the pool (buffer header lock held) */
void
pbm_janus_on_remove(BufferDesc *buf)
{
	if (janus_is_s[buf->buf_id])
	{
		janus_is_s[buf->buf_id] = 0;
		pg_atomic_fetch_sub_u32(&pbm->janus_s_count, 1);
	}
}

/*
 * Violations of the JANUS invariants, for pbm_check_invariants().  Meant for
 * an idle server: the bits and their counter are not updated atomically.
 */
int64
pbm_janus_check_invariants(void)
{
	int64		nbad = 0;
	uint32		nbits = 0;
	HASH_SEQ_STATUS status;
	PbmBgSegment *seg;

	for (int i = 0; i < NBuffers; i++)
	{
		BufferDesc *buf = GetBufferDescriptor(i);
		uint64		state = LockBufHdr(buf);

		if (janus_is_s[i])
		{
			nbits++;
			/* no S bit in a buffer without a page */
			if (BUF_STATE_GET_REFCOUNT(state) == 0 && !(state & BM_TAG_VALID))
				nbad++;
		}
		UnlockBufHdr(buf);
	}

	/* the S bits add up to the counter */
	if (nbits != pg_atomic_read_u32(&pbm->janus_s_count))
		nbad++;

	/* nscans is the length of the list of scans of each block group */
	LWLockAcquire(PbmBlocksLock, LW_SHARED);
	hash_seq_init(&status, pbm_bg_map);
	while ((seg = (PbmBgSegment *) hash_seq_search(&status)) != NULL)
	{
		for (int i = 0; i < PBM_BG_SEG_SIZE; i++)
		{
			PbmBlockGroup *bg = &seg->groups[i];
			slist_iter	iter;
			uint32		n = 0;
			uint32		counted;

			SpinLockAcquire(&bg->scan_lock);
			slist_foreach(iter, &bg->scans_list)
				n++;
			counted = pg_atomic_read_u32(&bg->nscans);
			SpinLockRelease(&bg->scan_lock);

			if (n != counted)
				nbad++;
		}
	}
	LWLockRelease(PbmBlocksLock);

	return nbad;
}
