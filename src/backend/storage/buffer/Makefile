#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for storage/buffer
#
# IDENTIFICATION
#    src/backend/storage/buffer/Makefile
#
#-------------------------------------------------------------------------

subdir = src/backend/storage/buffer
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global

OBJS = \
	buf_init.o \
	buf_table.o \
	bufmgr.o \
	freelist.o \
	localbuf.o \
	pbm.o \
	pbm_autopsy.o \
	pbm_events.o \
	pbm_evict.o \
	pbm_index.o \
	pbm_janus.o \
	pbm_scan.o \
	pbm_shmem.o

include $(top_srcdir)/src/backend/common.mk
