# Databricks notebook source
# MAGIC %md
# MAGIC # Unit tests
# MAGIC Runs the pytest suite in `test_functions/` against the `functions` package. The tests use small in-memory
# MAGIC DataFrames covering normal cases and the data quality edge cases found in the source data (junk in names,
# MAGIC duplicate Product IDs, orders with unknown products, unparseable dates, long-decimal profits, duplicate rows,
# MAGIC null keys).
# MAGIC
# MAGIC Does not read or write any table, so it can run before or after the pipeline. The last cell fails if any test fails.

# COMMAND ----------

import sys

import pytest

# Forget modules imported by an earlier run in this Python session, so edits to the code and tests are picked up.
for name in [m for m in sys.modules if m.split(".")[0] in ("functions", "test_functions")]:
    del sys.modules[name]

# The workspace folder is not a place for .pyc files or .pytest_cache.
sys.dont_write_bytecode = True

exit_code = pytest.main(["test_functions", "-v", "-p", "no:cacheprovider"])   # relative to this notebook's folder
assert exit_code == pytest.ExitCode.OK, f"pytest finished with {exit_code!r} - see output above"
