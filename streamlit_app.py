"""Entry point for Streamlit Community Cloud.

Community Cloud clones the repo, installs the root ``requirements.txt``
and runs one file. There is no Redpanda, Spark, MinIO, Nessie or Trino
behind it, so this pins the snapshot backend and then runs exactly the
dashboard that ``make up`` serves — same module, same SQL.

Locally this file is unnecessary: ``make up`` points Streamlit at
``serving/dashboard.py``, which picks the live backend on its own.
To see what the deployed copy looks like, ``make dashboard-snapshot``.
"""
import os

# setdefault, not assignment: a deployment that wants the live backend
# (an SSH tunnel to Trino, say) can still set DASHBOARD_BACKEND itself.
os.environ.setdefault("DASHBOARD_BACKEND", "snapshot")

import serving.dashboard  # noqa: E402,F401  — importing it *is* running it
