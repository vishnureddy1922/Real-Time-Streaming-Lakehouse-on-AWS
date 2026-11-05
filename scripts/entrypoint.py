"""EMR Serverless entrypoint: run any lakehouse module by name.

spark-submit entrypoint.py lakehouse.jobs.gold_batch
"""

import runpy
import sys

if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: entrypoint.py <module>")
    module = sys.argv[1]
    sys.argv = [module, *sys.argv[2:]]
    runpy.run_module(module, run_name="__main__")
