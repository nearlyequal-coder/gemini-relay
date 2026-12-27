#!/usr/bin/env python3
"""Plain failing stub agy for Phase 7 tests: exit code 3 with a
generic error that matches no model-classification pattern, so the
worker aborts with the generic agy_failed shape."""
import sys

sys.stderr.write("stub agy: something broke generically\n")
sys.exit(3)
