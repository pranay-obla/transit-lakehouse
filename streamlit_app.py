"""Run the dashboard with no stack behind it.

    pip install -r requirements.txt
    streamlit run streamlit_app.py

Four pip packages, no Docker, no Redpanda, Spark, MinIO, Nessie or
Trino. This pins the snapshot backend — DuckDB over the committed
Parquet in ``serving/snapshot/`` — and then runs exactly the dashboard
that ``make up`` serves. Same module, same SQL, 616 KB of real data
instead of a live feed.

With the stack up, this file is unnecessary: ``make up`` points
Streamlit at ``serving/dashboard.py``, which picks the live backend on
its own. ``make dashboard-snapshot`` serves the frozen copy from inside
the container instead, if you want them side by side.
"""
import os

# setdefault, not assignment: so DASHBOARD_BACKEND=live still works if
# you point this at a running Trino (an SSH tunnel, say).
os.environ.setdefault("DASHBOARD_BACKEND", "snapshot")

import serving.dashboard  # noqa: E402,F401  — importing it *is* running it
