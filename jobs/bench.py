"""spark-submit entry point -> openalex_lake.bench.runner.main (see that module for the CLI).

    spark-submit --master k8s://https://<MASTER_LAN_IP>:6443 ... local:///opt/app/jobs/bench.py --help
Works from a repo checkout (adds ../src to sys.path) or with the package installed in the image.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from openalex_lake.bench.runner import main  # noqa: E402

if __name__ == "__main__":
    main()
