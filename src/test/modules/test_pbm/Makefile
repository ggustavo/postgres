# src/test/modules/test_pbm/Makefile
#
# Replay test T7 of the PBM-sampling port: a standalone program, not a server
# module.  It is not part of the server binary and is not built by "make" at
# the top level; build it with "make -C src/test/modules/test_pbm".

PGFILEDESC = "test_pbm_replay - replays PBM eviction traces against the original code"
PGAPPICON = win32

PROGRAM = test_pbm_replay
OBJS = test_pbm_replay.o pbm_orig_est.o pbm_orig_evict.o pbm_orig_update.o pbm_orig_report.o pbm_unit.o pbm_unit_scans.o $(WIN32RES)

PG_CPPFLAGS = -I$(srcdir)
PG_LIBS_INTERNAL = $(libpq_pgport)

# the copied original code has its own style of comments and unused helpers
pbm_orig_est.o pbm_orig_evict.o pbm_orig_update.o pbm_orig_report.o: CFLAGS += -Wno-comment -Wno-unused-function -Wno-missing-prototypes

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_pbm
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
