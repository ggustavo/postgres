/*-------------------------------------------------------------------------
 *
 * pbm_unit_scans.c
 *	  Unit test (part of test_pbm_replay --unit, R5b) of the position reports
 *	  of index, bitmap and parallel sequential scans, without clock and
 *	  without server: the functions of the original (pbm_orig_report.c and
 *	  update_scan_speed_estimate() of pbm_orig_update.c, copied unchanged) and
 *	  the inline functions of storage/pbm_update.h that the server runs get
 *	  the same random sequences of events and instants, and the resulting
 *	  states must be equal bit for bit.
 *
 *	    - index scans: PBM_ReportIndexScanPosition() against the sequence of
 *	      pbm_idx_*() in the order of pbm_report_index_position(): counts per
 *	      bucket (0..32 buckets), key changes, tuple density, speed every
 *	      512 tuples and at 10 and 100, non-parallel, parallel leader and
 *	      parallel participant scans
 *	    - bitmap scans: internal_PBM_ReportBitmapScanPosition() (with
 *	      remove_bitmap_scan_from_block_range()) against pbm_bitmap_*() and
 *	      pbm_scan_speed()
 *	    - participants of a parallel sequential scan:
 *	      internal_PBM_ParallelWorker_ReportSeqScanPosition() against
 *	      pbm_par_*(), with 1..4 participants whose reports interleave
 *
 *	  The port wraps the arithmetic with atomics and locks (not covered by
 *	  this test; each field is written by the same expressions).  Known
 *	  difference outside the arithmetic: the original counts per bucket in
 *	  16 bits, the port in 32 (equal below 65536 tuples per bucket; the
 *	  sequences stay below).
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"
#include "pbm_orig_report.h"

#include <math.h>
#include <string.h>

#include "storage/pbm_update.h"

extern int	pbm_idx_scan_num_counts;
extern void update_scan_speed_estimate(unsigned long elapsed, uint32 blocks, ScanHashEntry *entry);

static uint64 rs = UINT64_C(0xD1B54A32D192ED03);

static uint64
rnd(void)
{
	rs ^= rs >> 12;
	rs ^= rs << 25;
	rs ^= rs >> 27;
	return rs * UINT64_C(2685821657736338717);
}

static uint64
gap(void)
{
	switch (rnd() % 6)
	{
		case 0:
			return 0;
		case 1:
			return 1 + rnd() % 100;
		case 2:
			return rnd() % 100000;
		case 3:
			return rnd() % 10000000;
		case 4:
			return rnd() % UINT64_C(1000000000);
		default:
			return rnd() % UINT64_C(100000000000);
	}
}

static bool
same_double(double a, double b)
{
	return memcmp(&a, &b, sizeof(double)) == 0;
}

static bool
same_float(float a, float b)
{
	return memcmp(&a, &b, sizeof(float)) == 0;
}

/* ---- index scans ---- */

/* state of the port model: plain fields, written in the order of pbm_report_index_position() */
typedef struct IdxModel
{
	uint64		total_count;
	uint32		counts[64];
	BlockNumber cur_blk;
	BlockNumber max_blk_prev_key;
	BlockNumber first_blk_cur_key;
	uint64		count_this_loop;
	uint64		count_this_key;
	double		tuple_density;
	double		est_speed;
	uint64		last_stats_update_count;
	uint64		last_stats_update_t;
} IdxModel;

static void
idx_model_report(IdxModel *m, BlockNumber blk, bool leader, uint64 now)
{
	uint64		cur_cnt = ++m->total_count;

	if (pbm_idx_scan_num_counts > 0)
		m->counts[blk % pbm_idx_scan_num_counts] += 1;

	if (leader)
	{
		BlockNumber prev = m->cur_blk;

		m->cur_blk = blk;
		if (pbm_idx_new_key(blk, prev))
		{
			BlockNumber prev_first;
			uint64		prev_count;
			uint64		prev_range;

			m->max_blk_prev_key = prev;
			prev_first = m->first_blk_cur_key;
			m->first_blk_cur_key = blk;
			prev_range = pbm_idx_prev_range(prev, prev_first);
			prev_count = m->count_this_key;
			m->count_this_key = 0;

			if (prev_count > 4)
				m->tuple_density = pbm_idx_density(m->tuple_density, prev_count, prev_range);
		}
	}
	m->count_this_loop += 1;
	m->count_this_key += 1;

	if (pbm_idx_speed_due(cur_cnt))
	{
		if (cur_cnt > m->last_stats_update_count)
		{
			uint64		t_elapsed = now - m->last_stats_update_t;
			uint64		tuples_elapsed = cur_cnt - m->last_stats_update_count;

			m->est_speed = pbm_idx_speed(tuples_elapsed, t_elapsed);
			m->last_stats_update_count = cur_cnt;
			m->last_stats_update_t = now;
		}
	}
}

static bool
idx_equal(const IndexScanStatsEntry *o, const IdxModel *m)
{
	if (o->total_count != m->total_count || o->cur_blk != m->cur_blk ||
		o->max_blk_prev_key != m->max_blk_prev_key ||
		o->first_blk_cur_key != m->first_blk_cur_key ||
		o->count_this_loop != m->count_this_loop ||
		o->count_this_key != m->count_this_key ||
		!same_double(o->tuple_density, m->tuple_density) ||
		!same_double(o->est_speed, m->est_speed) ||
		o->last_stats_update_count != m->last_stats_update_count ||
		o->last_stats_update_t != m->last_stats_update_t)
		return false;
	for (int i = 0; i < pbm_idx_scan_num_counts; i++)
		if (o->counts[i] != m->counts[i])
			return false;
	return true;
}

static long
test_index(long *nseq, long *nupd)
{
	long		nfail = 0;

	for (int seq = 0; seq < 3000; seq++)
	{
		IndexScanStatsEntry o;
		IdxModel	m;
		struct ParallelIndexScanDescData pscan;
		struct IndexScanDescData scandesc;
		int			mode = (int) (rnd() % 4);	/* 0 plain, 1 parallel leader, 2 participant, 3 not registered */
		bool		leader = (mode == 0 || mode == 1);
		int			len = 1 + (int) (rnd() % 3000);
		uint64		now = rnd() % 1000000;
		BlockNumber nblocks = 1 + (BlockNumber) (rnd() % 100000);
		BlockNumber blk = (BlockNumber) (rnd() % nblocks);
		int			p_new_key = 1 + (int) (rnd() % 200);	/* 1 in p_new_key tuples goes back */

		pbm_idx_scan_num_counts = (rnd() % 3 == 0) ? 0 : 1 + (int) (rnd() % 32);

		memset(&o, 0, sizeof(o));
		memset(&m, 0, sizeof(m));
		o.cur_blk = m.cur_blk = InvalidBlockNumber;
		o.max_blk_prev_key = m.max_blk_prev_key = InvalidBlockNumber;
		o.first_blk_cur_key = m.first_blk_cur_key = InvalidBlockNumber;
		o.plan_rows = 1;		/* below PBM_TRAILING_IDX_MIN_ROWS: no marker */

		memset(&scandesc, 0, sizeof(scandesc));
		memset(&pscan, 0, sizeof(pscan));
		if (mode == 0)
			scandesc.pbm_stats = &o;
		else if (mode == 1)
		{
			scandesc.pbm_stats = &o;
			scandesc.parallel_scan = &pscan;
			pscan.pbm_stats = &o;
		}
		else if (mode == 2)
		{
			scandesc.parallel_scan = &pscan;
			pscan.pbm_stats = &o;
		}

		(*nseq)++;
		for (int i = 0; i < len; i++)
		{
			/* the heap block of the next tuple: forward, same, jump, or back (a new key) */
			if (rnd() % p_new_key == 0)
				blk = (BlockNumber) (rnd() % nblocks);
			else if (rnd() % 4 != 0)
				blk = (blk + (BlockNumber) (rnd() % 3)) % nblocks;
			else
				blk = (blk + (BlockNumber) (rnd() % 50)) % nblocks;
			now += gap();

			scandesc.xs_heaptid.blkid = blk;
			report_now_ns = (unsigned long) now;
			PBM_ReportIndexScanPosition(&scandesc);
			if (mode != 3)
				idx_model_report(&m, blk, leader, now);
			(*nupd)++;

			if (!idx_equal(&o, &m))
			{
				if (nfail < 5)
					fprintf(stderr, "INDEX MISMATCH seq %d tuple %d (mode %d, %d buckets): original total %" PRIu64
							" cur %u key_first %u prev_key %u this_key %" PRIu64 " density %.17g speed %.17g;"
							" port total %" PRIu64 " cur %u key_first %u prev_key %u this_key %" PRIu64
							" density %.17g speed %.17g\n",
							seq, i, mode, pbm_idx_scan_num_counts,
							o.total_count, o.cur_blk, o.first_blk_cur_key, o.max_blk_prev_key,
							o.count_this_key, o.tuple_density, o.est_speed,
							m.total_count, m.cur_blk, m.first_blk_cur_key, m.max_blk_prev_key,
							m.count_this_key, m.tuple_density, m.est_speed);
				nfail++;
				break;
			}
		}
	}
	pbm_idx_scan_num_counts = 0;
	return nfail;
}

/* ---- bitmap scans ---- */
static long
test_bitmap(long *nseq, long *nupd)
{
	long		nfail = 0;

	for (int seq = 0; seq < 5000; seq++)
	{
		struct BitmapHeapScanState st;
		ScanHashEntry e;
		struct bg_ct_pair items[64];
		PbmBmGroup	groups[64];
		int			len = 1 + (int) (rnd() % 60);
		uint32		g = (uint32) (rnd() % 1000);
		uint64		now = rnd() % 1000000;
		uint32		last_pos_p;
		uint64		last_time_p;
		int			idx_p = 0;
		uint32		blocks_p;
		float		speed_p = 0.5f;
		uint32		blocks_scanned_p = 0;
		int			k;

		memset(&st, 0, sizeof(st));
		memset(&e, 0, sizeof(e));
		e.data.stats.est_speed = speed_p;
		st.pbmSharedScanData = &e;
		for (int i = 0; i < len; i++)
		{
			g += 1 + (uint32) (rnd() % 20);
			items[i].block_group = g;
			items[i].blk_cnt = (uint16) (1 + rnd() % 128);
			groups[i].group = g;
			groups[i].nblocks = items[i].blk_cnt;
		}
		st.pbmLocalScanData.block_groups.len = len;
		st.pbmLocalScanData.block_groups.cap = 64;
		st.pbmLocalScanData.block_groups.items = items;
		st.pbmLocalScanData.vec_idx = 0;
		st.pbmLocalScanData.last_report_time = (unsigned long) now;
		st.pbmLocalScanData.last_pos = 0;
		last_time_p = now;
		last_pos_p = 0;

		(*nseq)++;
		k = 0;
		while (k < len)
		{
			/* report at the first block of a later group (or the first group: nothing passed) */
			uint32		pos;
			uint32		bg;
			bool		skip;

			if (k == 0 && rnd() % 2 == 0)
				k = 0;
			else
				k += 1 + (int) (rnd() % 3);
			if (k >= len)
				break;
			bg = groups[k].group;
			pos = (bg << PBM_BLOCK_GROUP_SHIFT) + (uint32) (rnd() % 128);
			now += gap();

			report_now_ns = (unsigned long) now;
			internal_PBM_ReportBitmapScanPosition(&st, pos);
			(*nupd)++;

			/* the port */
			skip = pbm_bitmap_nothing_passed(groups, len, bg);
			if (!skip)
			{
				uint64		elapsed = now - last_time_p;

				idx_p = pbm_bitmap_passed(groups, len, idx_p, bg, &blocks_p);
				blocks_scanned_p += blocks_p;
				speed_p = pbm_scan_speed(blocks_p, elapsed);
				last_time_p = now;
				last_pos_p = pos;
			}

			if (st.pbmLocalScanData.vec_idx != idx_p ||
				st.pbmLocalScanData.last_pos != last_pos_p ||
				st.pbmLocalScanData.last_report_time != last_time_p ||
				e.data.stats.blocks_scanned != blocks_scanned_p ||
				!same_float(e.data.stats.est_speed, speed_p))
			{
				if (nfail < 5)
					fprintf(stderr, "BITMAP MISMATCH seq %d group index %d: original idx %d scanned %u speed %g;"
							" port idx %d scanned %u speed %g\n",
							seq, k, st.pbmLocalScanData.vec_idx, e.data.stats.blocks_scanned,
							e.data.stats.est_speed, idx_p, blocks_scanned_p, speed_p);
				nfail++;
				break;
			}
		}
	}
	return nfail;
}

/* ---- participants of a parallel sequential scan ---- */
static long
test_parallel(long *nseq, long *nupd)
{
	long		nfail = 0;

	for (int seq = 0; seq < 5000; seq++)
	{
		struct ParallelBlockTableScanDescData ps;
		ParallelBlockTableScanWorkerData ow[4];
		struct HeapScanDescData scan[4];
		ScanHashEntry e;
		PbmOrigShared shared;
		/* the port model */
		BlockNumber m_last_pos[4];
		BlockNumber m_since[4];
		uint64		m_time[4];
		float		m_speed[4];
		uint32		m_nscanned = 0;
		float		m_overall = 0.0f;
		int			nw = 1 + (int) (rnd() % 4);
		BlockNumber nblocks = 1 + (BlockNumber) (rnd() % 200000);
		uint64		now = rnd() % 1000000;
		int			len = 1 + (int) (rnd() % 300);

		memset(&ps, 0, sizeof(ps));
		memset(&e, 0, sizeof(e));
		memset(ow, 0, sizeof(ow));
		memset(scan, 0, sizeof(scan));
		shared.initial_est_speed = 0.0001f;
		pbm = &shared;
		e.data.nblocks = nblocks;
		e.data.stats.est_speed = 0.0f;
		ps.pbmSharedScanData = &e;
		ps.pbm_nscanned = 0;
		ps.phs_nallocated = rnd() % 1000;

		for (int w = 0; w < nw; w++)
		{
			BlockNumber pos = (BlockNumber) (rnd() % nblocks);

			ow[w].pbm_last_reported_pos = m_last_pos[w] = pos;
			ow[w].pbm_last_report_time = (unsigned long) now;
			m_time[w] = now;
			ow[w].pbm_scanned_since_last_report = m_since[w] = 0;
			ow[w].pbm_worker_speed = m_speed[w] = 0.0f;
			ow[w].phsw_chunk_size = (uint32) (1 + rnd() % 1000);
			scan[w].rs_parallelworkerdata = &ow[w];
			/* participant 0 is the leader */
			scan[w].pbmSharedScanData = (w == 0) ? &e : NULL;
		}

		(*nseq)++;
		for (int i = 0; i < len; i++)
		{
			int			w = (int) (rnd() % nw);
			BlockNumber cur_page = (BlockNumber) (rnd() % nblocks);
			BlockNumber new_page = (rnd() % 20 == 0) ? InvalidBlockNumber : (BlockNumber) (rnd() % nblocks);
			uint32		walked = (rnd() % 3 == 0) ? (uint32) (rnd() % 400) : (uint32) (rnd() % 8);
			BlockNumber last_reported,
						blocks_elapsed;
			float		delta;
			uint32		lo,
						hi;
			bool		changed;

			/* the heap scan counts the blocks it consumes between two reports */
			ow[w].pbm_scanned_since_last_report += walked;
			m_since[w] += walked;
			now += gap();

			report_now_ns = (unsigned long) now;
			ps.phs_nallocated += rnd() % 5;
			internal_PBM_ParallelWorker_ReportSeqScanPosition(&scan[w], &ps, cur_page, new_page);
			(*nupd)++;

			/* the port, in the order of pbm_parallel_report_internal() */
			changed = pbm_par_worker_report(&m_last_pos[w], &m_since[w], &m_time[w], &m_speed[w],
											now, new_page, &last_reported, &blocks_elapsed, &delta);
			m_nscanned += blocks_elapsed;
			if (changed)
				m_overall += delta;
			pbm_par_removal_range(last_reported, cur_page, nblocks, &lo, &hi);

			if (ow[w].pbm_last_reported_pos != m_last_pos[w] ||
				ow[w].pbm_scanned_since_last_report != m_since[w] ||
				ow[w].pbm_last_report_time != m_time[w] ||
				!same_float(ow[w].pbm_worker_speed, m_speed[w]) ||
				ps.pbm_nscanned != m_nscanned ||
				!same_float(ps.pbm_est_scan_speed, m_overall) ||
				report_lo != lo || report_hi != hi)
			{
				if (nfail < 5)
					fprintf(stderr, "PARALLEL MISMATCH seq %d report %d (worker %d of %d): original scanned %u overall %g"
							" worker speed %g range [%u,%u); port scanned %u overall %g worker speed %g range [%u,%u)\n",
							seq, i, w, nw, ps.pbm_nscanned, ps.pbm_est_scan_speed, ow[w].pbm_worker_speed,
							report_lo, report_hi, m_nscanned, m_overall, m_speed[w], lo, hi);
				nfail++;
				break;
			}

			/* the leader publishes the statistics of the scan */
			if (w == 0)
			{
				float		sp = pbm_par_leader_speed(m_overall, shared.initial_est_speed);

				if (e.data.stats.blocks_scanned != m_nscanned ||
					!same_float(e.data.stats.est_speed, sp) ||
					e.data.pseq.nalloced != ps.phs_nallocated ||
					e.data.pseq.chunk_size != ow[0].phsw_chunk_size)
				{
					if (nfail < 5)
						fprintf(stderr, "PARALLEL LEADER MISMATCH seq %d report %d: original scanned %u speed %g;"
								" port scanned %u speed %g\n",
								seq, i, e.data.stats.blocks_scanned, e.data.stats.est_speed, m_nscanned, sp);
					nfail++;
					break;
				}
			}
		}
	}
	pbm = NULL;
	return nfail;
}

extern long pbm_unit_scan_reports(void);

long
pbm_unit_scan_reports(void)
{
	long		nfail = 0;
	long		ni = 0,
				nib = 0,
				nb = 0,
				nbb = 0,
				np = 0,
				npb = 0;

	nfail += test_index(&ni, &nib);
	nfail += test_bitmap(&nb, &nbb);
	nfail += test_parallel(&np, &npb);
	printf("unit test (R5b): index scans %ld sequences / %ld position reports; bitmap scans %ld / %ld;"
		   " parallel participants %ld / %ld; %ld mismatches\n",
		   ni, nib, nb, nbb, np, npb, nfail);
	return nfail;
}
