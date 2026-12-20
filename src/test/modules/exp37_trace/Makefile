MODULE_big = exp37_trace
OBJS = exp37_trace.o
EXTENSION = exp37_trace
DATA = exp37_trace--1.0.sql
PGFILEDESC = "exp37_trace - bounded capture for the isolated EXP-37 build"

ifdef USE_PGXS
PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/exp37_trace
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
