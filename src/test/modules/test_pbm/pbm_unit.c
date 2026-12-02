/*-------------------------------------------------------------------------
 *
 * pbm_unit.c
 *	  Unit test (test_pbm_replay --unit) of the state updates of the PBM,
 *	  without clock and without server: the code of the original
 *	  (pbm_orig_update.c, copied unchanged) and the inline functions that the
 *	  server runs (storage/pbm_update.h, the same header that pbm.c and
 *	  pbm_scan.c include) get the same sequences of instants and must give
 *	  equal results bit for bit.
 *
 *	    - access frequency: update_buffer_recent_access() against
 *	      pbm_buffer_access_update(), 10^4 random sequences of 1..60 accesses
 *	      with gaps of 0 to 10^12 ns and steps backwards in time
 *	    - speed of a sequential scan: update_scan_speed_estimate() and the
 *	      block count of internal_PBM_ReportSeqScanPosition() against
 *	      pbm_scan_speed() and pbm_seq_blocks_since(), including a zero
 *	      interval (the float division gives inf, never NaN, because the
 *	      block count is at least 1)
 *
 *-------------------------------------------------------------------------
 */
#include "pbm_orig_env.h"

#include <math.h>
#include <string.h>

#include "storage/pbm_update.h"

extern void update_buffer_recent_access(PbmBufferDescStats *stats, uint64 now);
extern void update_scan_speed_estimate(unsigned long elapsed, uint32 blocks, ScanHashEntry *entry);

static uint64 rng_state = UINT64_C(0x9E3779B97F4A7C15);

static uint64
rnd(void)
{
	/* xorshift64* */
	rng_state ^= rng_state >> 12;
	rng_state ^= rng_state << 25;
	rng_state ^= rng_state >> 27;
	return rng_state * UINT64_C(2685821657736338717);
}

static uint64
gap(void)
{
	switch (rnd() % 7)
	{
		case 0:
			return 0;
		case 1:
			return 1;
		case 2:
			return rnd() % 1000;
		case 3:
			return rnd() % 1000000;
		case 4:
			return rnd() % 1000000000;
		case 5:
			return rnd() % UINT64_C(1000000000000);
		default:
			return 1000000000 + rnd() % 1000;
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

extern int	pbm_unit_test(void);
extern long pbm_unit_scan_reports(void);

int
pbm_unit_test(void)
{
	long		nfail = 0;
	long		naccess = 0;
	long		nspeed = 0;

	/* ---- access frequency ---- */
	for (int seq = 0; seq < 10000; seq++)
	{
		PbmBufferDescStats a;
		int32		n = 0;
		double		avg = 0;
		uint64		last = 0;
		uint64		now = rnd() % 1000000;
		int			len = 1 + (int) (rnd() % 60);

		memset(&a, 0, sizeof(a));

		for (int i = 0; i < len; i++)
		{
			if (i > 0 && rnd() % 10 == 0)
				now = (now > gap()) ? now - gap() : now;	/* a step backwards */
			else
				now += gap();

			update_buffer_recent_access(&a, now);
			pbm_buffer_access_update(&n, &avg, &last, now);
			naccess++;

			if (a.nrecent_accesses != n || !same_double(a.avg_recent_inter_access, avg) ||
				a.last_access != last)
			{
				if (nfail < 5)
					fprintf(stderr, "FREQ MISMATCH seq %d access %d: original n=%d avg=%.17g last=%" PRIu64
							", port n=%d avg=%.17g last=%" PRIu64 "\n",
							seq, i, a.nrecent_accesses, a.avg_recent_inter_access, a.last_access,
							n, avg, last);
				nfail++;
				break;
			}
		}
	}

	/* ---- speed of a sequential scan ---- */
	for (int it = 0; it < 100000; it++)
	{
		ScanHashEntry e;
		SharedScanStats st;
		BlockNumber nblocks = 1 + (BlockNumber) (rnd() % 100000);
		BlockNumber last_pos = (BlockNumber) (rnd() % nblocks);
		BlockNumber pos = (BlockNumber) (rnd() % nblocks);
		uint64		elapsed = (rnd() % 20 == 0) ? 0 : gap();
		BlockNumber blocks_o;
		uint32		blocks_p;
		bool		wrapped = false;
		BlockNumber start_scanned = (BlockNumber) (rnd() % 100000);

		/* the block count of internal_PBM_ReportSeqScanPosition(), as in the original */
		if (pos > last_pos)
			blocks_o = pos - last_pos;
		else
			blocks_o = pos + nblocks - last_pos;
		blocks_p = pbm_seq_blocks_since(pos, last_pos, nblocks, &wrapped);

		memset(&e, 0, sizeof(e));
		e.data.stats.blocks_scanned = start_scanned;
		e.data.stats.est_speed = 0.5f;
		update_scan_speed_estimate((unsigned long) elapsed, blocks_o, &e);

		st.blocks_scanned = start_scanned + blocks_p;
		st.est_speed = pbm_scan_speed(blocks_p, elapsed);
		nspeed++;

		if (blocks_o != blocks_p || wrapped != (pos <= last_pos) ||
			e.data.stats.blocks_scanned != st.blocks_scanned ||
			!same_float(e.data.stats.est_speed, st.est_speed) ||
			(blocks_p > 0 && isnan(st.est_speed)))
		{
			if (nfail < 5)
				fprintf(stderr, "SPEED MISMATCH: pos %u last %u nblocks %u elapsed %" PRIu64
						": original blocks %u speed %g, port blocks %u speed %g\n",
						pos, last_pos, nblocks, elapsed, blocks_o, e.data.stats.est_speed,
						blocks_p, st.est_speed);
			nfail++;
		}
	}

	printf("unit test: %ld access updates in 10000 sequences, %ld speed updates, %ld mismatches\n",
		   naccess, nspeed, nfail);

	/* ---- position reports of index, bitmap and parallel scans (R5b) ---- */
	nfail += pbm_unit_scan_reports();
	printf("%s\n", nfail == 0 ? "unit test: PASS" : "unit test: FAIL");
	return nfail == 0 ? 0 : 1;
}
