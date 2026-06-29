"""
ELT Pipeline Orchestrator

Usage:
  python main.py                        # batch: consume 60s, then transform + load
  python main.py --timeout 120          # batch with custom window
  python main.py --streaming            # continuous consumer (no transform)
  python main.py --transform-only       # skip consume, re-run transform + load
"""
import argparse
import time

from etl.consumer import run_consumer
from etl.transform import run_transform
from etl.load import run_load


def main():
    parser = argparse.ArgumentParser(description="MongoDB → Kafka ELT Pipeline")
    parser.add_argument("--streaming",        action="store_true", help="Run continuous Kafka consumer")
    parser.add_argument("--transform-only",  action="store_true", help="Skip consume; re-run transform + load")
    parser.add_argument("--timeout",         type=int, default=60, help="Batch consumer timeout in seconds (fallback if not drained)")
    parser.add_argument("--auto-transform",  type=int, default=0,  help="In streaming mode, run transform+load every N seconds (0 = disabled)")
    args = parser.parse_args()

    start = time.time()
    print("=" * 50)
    print("  MONGO-KAFKA ELT PIPELINE STARTING")
    print("=" * 50)

    if args.streaming:
        interval = args.auto_transform
        label = f", auto-transform every {interval}s" if interval > 0 else ""
        print(f"[MODE] Streaming — consumer runs until Ctrl+C{label}")
        run_consumer(batch_mode=False, auto_transform_interval=interval)

    elif args.transform_only:
        print("[MODE] Transform-only — skipping consume")
        print()
        run_transform()
        print()
        run_load()

    else:
        print(f"[MODE] Batch — consuming for {args.timeout}s then transform + load")
        run_consumer(batch_mode=True, batch_timeout_seconds=args.timeout)
        print()
        run_transform()
        print()
        run_load()

    elapsed = round(time.time() - start, 1)
    print()
    print("=" * 50)
    print(f"  PIPELINE COMPLETE  ({elapsed}s)")
    print("=" * 50)


if __name__ == "__main__":
    main()
