#!/usr/bin/env python3
"""Transitional CI entry point — the benchmark harness is C++ now
(bench/bench.cpp, driven by bench/run.sh). No measurement logic here.

The CI workflow still calls:
  python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed
because the gh token lacks the workflow scope to edit
.github/workflows/bench.yml. Edit that line via the GitHub web UI to:
  bash bench/run.sh compare --ramp 50000,100000,200000 --duration 5 --workload mixed
then delete this file.

Dominic's order: minimum 50k connections, no more 1k benchmarks.
Until the workflow is edited, this shim runs the 50k+ ramp
regardless of the levels the workflow passes, and says so loudly.
Results files record the true levels.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
print("compare.py shim: running C++ harness, ramp 50000,100000,200000 "
      "(workflow levels superseded; see bench/STATUS.md)",
      file=sys.stderr)
os.execv("/bin/bash", ["bash", os.path.join(HERE, "run.sh"), "compare",
                       "--ramp", "50000,100000,200000",
                       "--duration", "5", "--workload", "mixed"])
