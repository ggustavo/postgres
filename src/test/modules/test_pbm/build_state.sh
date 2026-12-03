#!/bin/sh
# Builds test_pbm_state: the ORIGINAL pbm.c (postgres-pbm, pbm_part4, PostgreSQL 14.3, not modified)
# plus the harness, against the headers of the ORIGINAL tree.  Nothing is written in the original
# tree: the PostgreSQL 14 headers are generated in a separate build directory.
#
#   build_state.sh [builddir]        (default /var/tmp/pg14cfg; output: builddir/t1/test_pbm_state)
set -e
ORIG=${ORIG:-/var/lib/openbot/OpenBot/Shared/research/pbm/work/p4}
CFG=${1:-/var/tmp/pg14cfg}
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=$CFG/t1
# The original's default block group is 2^5 blocks; the port (and test_pbm_replay) use 2^7 (128 blocks, 1 MiB),
# so the original is configured with the same value.
SHIFT=${PBMSHIFT:-7}
if ! grep -q "define PBM_BLOCK_GROUP_SHIFT $SHIFT\$" "$CFG/src/include/pg_config.h" 2>/dev/null; then
	rm -rf "$CFG/src" "$CFG/config.status" "$CFG/GNUmakefile"
	mkdir -p "$CFG"
	(cd "$CFG" && "$ORIG/configure" --without-readline --without-zlib --without-icu --with-pbmblockshift=$SHIFT >configure.log 2>&1 \
		&& make -C src/backend generated-headers >gh.log 2>&1)
fi
mkdir -p "$OUT"
CF="-O1 -g -w -I$CFG/src/include -I$ORIG/src/include"
gcc $CF -c "$ORIG/src/backend/storage/buffer/pbm.c" -o "$OUT/pbm_orig.o"
gcc $CF -c "$HERE/test_pbm_state.c" -o "$OUT/test_pbm_state.o"
gcc -o "$OUT/test_pbm_state" "$OUT/test_pbm_state.o" "$OUT/pbm_orig.o" -lm
echo "built $OUT/test_pbm_state (original pbm.c sha1: $(sha1sum "$ORIG/src/backend/storage/buffer/pbm.c" | cut -c1-12))"
