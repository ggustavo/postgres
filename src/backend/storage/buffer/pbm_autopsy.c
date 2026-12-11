/*-------------------------------------------------------------------------
 *
 * pbm_autopsy.c
 *	  EXP-15 (test version only): where do the disk reads of the PBM come
 *	  from?  With pbm_debug_autopsy on, every eviction is written to a "ghost"
 *	  vector (4M entries of 16 bytes, indexed by the hash of the BufferTag),
 *	  and every read miss looks the page up: a page found was evicted before
 *	  and is read again (counted by the class of the eviction); a page not
 *	  found is a first read or a lost entry.  Races between backends are
 *	  accepted (approximate counts, no lock).  Nothing here changes a decision
 *	  of the PBM, and with the GUC off nothing is allocated or executed.
 *
 * IDENTIFICATION
 *	  src/backend/storage/buffer/pbm_autopsy.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "funcapi.h"
#include "storage/pbm_internal.h"
#include "utils/builtins.h"
#include "utils/tuplestore.h"

#define PBM_AUT_VALID	0x100

static const char *const aut_class_names[PBM_AUT_NCLASS] =
{"nr", "seq", "idx", "trail", "rnd", "freq"};

static inline uint32
aut_ms(uint64 ns)
{
	return (uint32) (ns / 1000000);
}

static inline PbmGhostEntry *
aut_entry(uint32 hash)
{
	/* the hash is the same one the buffer mapping uses (BufTableHashCode) */
	return &pbm_aut->ghost[hash >> (32 - PBM_AUT_GHOST_BITS)];
}

static inline void
aut_add(PbmAutCounter c, uint64 n)
{
	pg_atomic_fetch_add_u64(&pbm_aut->c[c], n);
}

/* A victim was chosen: remember the page and why it was chosen */
void
pbm_autopsy_evict(const BufferTag *tag, uint8 cls, uint64 pred_ns)
{
	uint32		hash;
	PbmGhostEntry *e;

	if (pbm_aut == NULL)
		return;

	hash = BufTableHashCode((BufferTag *) tag);
	e = aut_entry(hash);
	if ((e->cls & PBM_AUT_VALID) && e->check != hash)
		aut_add(AUT_GHOST_OVERWRITTEN, 1);

	e->check = hash;
	e->evict_ms = aut_ms(pbm_now_ns());
	e->pred_ms = (pred_ns == PBM_NOT_REQUESTED || pred_ns / 1000000 >= PG_UINT32_MAX) ?
		PG_UINT32_MAX : aut_ms(pred_ns);
	e->cls = cls | PBM_AUT_VALID;
	aut_add((PbmAutCounter) (AUT_EVICT + (cls & PBM_AUT_CLSMASK)), 1);
}

/* A read miss in BufferAlloc (not a relation extension) */
void
pbm_autopsy_miss(const struct buftag *tagp)
{
	const BufferTag *tag = tagp;
	uint32		hash = BufTableHashCode((BufferTag *) tag);
	PbmGhostEntry *e;
	int			slot = -1;
	bool		found;

	if (pbm_aut == NULL)
		return;

	e = aut_entry(hash);
	aut_add(AUT_CALLS, 1);

	/* per relation: the first PBM_AUT_NRELS relations seen */
	for (int i = 0; i < PBM_AUT_NRELS && tag->relNumber >= FirstNormalObjectId; i++)
	{
		uint32		cur = pg_atomic_read_u32(&pbm_aut->rel_number[i]);

		if (cur == 0)
		{
			uint32		expected = 0;

			if (pg_atomic_compare_exchange_u32(&pbm_aut->rel_number[i], &expected,
											   tag->relNumber))
			{
				slot = i;
				break;
			}
			cur = expected;
		}
		if (cur == tag->relNumber)
		{
			slot = i;
			break;
		}
	}
	if (slot >= 0)
		pg_atomic_fetch_add_u64(&pbm_aut->rel_miss[slot], 1);

	found = (e->cls & PBM_AUT_VALID) && e->check == hash;
	if (!found)
	{
		aut_add(AUT_MISS_FIRST, 1);
		pbm_aut_last_miss = 0x80 | 7;	/* EXP-18: no ghost */
		return;
	}
	else
	{
		uint32		cls = e->cls & 0xff;
		bool		grp = (cls & PBM_AUT_GROUPREST) != 0;	/* EXP-18 */
		uint32		since = aut_ms(pbm_now_ns()) - e->evict_ms;
		uint32		pred = e->pred_ms;
		bool		early = false;

		e->cls = 0;
		cls &= PBM_AUT_CLSMASK;
		if (cls >= PBM_AUT_NCLASS)
			cls = PBM_AUT_RND;
		aut_add((PbmAutCounter) (AUT_REREAD + cls), 1);

		if (cls == PBM_AUT_NR)
		{
			if (slot >= 0)
				pg_atomic_fetch_add_u64(&pbm_aut->rel_reread_nr[slot], 1);
			if (since < 1000)
				aut_add(AUT_NR_LT1S, 1);
			else if (since < 10000)
				aut_add(AUT_NR_1TO10S, 1);
			else if (since < 60000)
				aut_add(AUT_NR_10TO60S, 1);
			else
				aut_add(AUT_NR_GE60S, 1);
		}
		else if (cls != PBM_AUT_RND && since < pred)
		{
			aut_add((PbmAutCounter) (AUT_EARLY + cls), 1);
			early = true;
		}

		/*
		 * EXP-18: miss code for the access trace (see pbm_trace_access):
		 * bits 0-2 class, 3 early, 4 group, 5-6 time since the eviction.
		 */
		pbm_aut_last_miss = 0x80 | (uint8) cls | (early ? 0x08 : 0) |
			(grp ? 0x10 : 0) |
			(since < 1000 ? 0 : since < 10000 ? 0x20 : since < 60000 ? 0x40 : 0x60);
	}
}

static void
aut_row(ReturnSetInfo *rsinfo, const char *name, uint64 value)
{
	Datum		values[2];
	bool		nulls[2] = {false, false};

	values[0] = CStringGetTextDatum(name);
	values[1] = Int64GetDatum((int64) value);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

void
pbm_autopsy_stats(ReturnSetInfo *rsinfo)
{
	char		name[64];

	if (pbm_aut == NULL)
		return;

	aut_row(rsinfo, "aut_calls", pg_atomic_read_u64(&pbm_aut->c[AUT_CALLS]));
	aut_row(rsinfo, "aut_miss_first", pg_atomic_read_u64(&pbm_aut->c[AUT_MISS_FIRST]));
	aut_row(rsinfo, "aut_ghost_overwritten",
			pg_atomic_read_u64(&pbm_aut->c[AUT_GHOST_OVERWRITTEN]));
	for (int k = 0; k < PBM_AUT_NCLASS; k++)
	{
		snprintf(name, sizeof(name), "aut_evict_%s", aut_class_names[k]);
		aut_row(rsinfo, name, pg_atomic_read_u64(&pbm_aut->c[AUT_EVICT + k]));
	}
	for (int k = 0; k < PBM_AUT_NCLASS; k++)
	{
		snprintf(name, sizeof(name), "aut_reread_%s", aut_class_names[k]);
		aut_row(rsinfo, name, pg_atomic_read_u64(&pbm_aut->c[AUT_REREAD + k]));
	}
	for (int k = 0; k < PBM_AUT_NCLASS; k++)
	{
		if (k == PBM_AUT_NR || k == PBM_AUT_RND)
			continue;
		snprintf(name, sizeof(name), "aut_reread_%s_early", aut_class_names[k]);
		aut_row(rsinfo, name, pg_atomic_read_u64(&pbm_aut->c[AUT_EARLY + k]));
	}
	aut_row(rsinfo, "aut_reread_nr_lt1s", pg_atomic_read_u64(&pbm_aut->c[AUT_NR_LT1S]));
	aut_row(rsinfo, "aut_reread_nr_1to10s", pg_atomic_read_u64(&pbm_aut->c[AUT_NR_1TO10S]));
	aut_row(rsinfo, "aut_reread_nr_10to60s", pg_atomic_read_u64(&pbm_aut->c[AUT_NR_10TO60S]));
	aut_row(rsinfo, "aut_reread_nr_ge60s", pg_atomic_read_u64(&pbm_aut->c[AUT_NR_GE60S]));
	for (int i = 0; i < PBM_AUT_NRELS; i++)
	{
		snprintf(name, sizeof(name), "aut_rel%d_relnumber", i);
		aut_row(rsinfo, name, pg_atomic_read_u32(&pbm_aut->rel_number[i]));
		snprintf(name, sizeof(name), "aut_rel%d_miss", i);
		aut_row(rsinfo, name, pg_atomic_read_u64(&pbm_aut->rel_miss[i]));
		snprintf(name, sizeof(name), "aut_rel%d_reread_nr", i);
		aut_row(rsinfo, name, pg_atomic_read_u64(&pbm_aut->rel_reread_nr[i]));
	}
}
