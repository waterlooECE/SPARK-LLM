"""Recount fixed Study 9 sources using the default 7B preset."""

import os
from pathlib import Path
import sys


if __name__ == "__main__":
    script = Path(__file__).with_name("prepare_model_workloads.py")
    os.execv(sys.executable, [sys.executable, str(script), *sys.argv[1:]])
