# Build this helper separately from the frozen debug installation.
MODULES = read_diag
PGFILEDESC = "read_diag - EXP-32 controlled scans and final snapshot"

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
