import argparse
import psutil
import json
import os
from datetime import datetime
from pipeline_setup import pipeline_setup
from baseline_metrics import baseline_metrics
from work_stealing import work_stealing
from compare_strategies import compare_strategies
from config import DEFAULT_THRESHOLD


def validate_environment():
    """Check available system resources before running experiments"""
    # Get memory info from psutil
    mem = psutil.virtual_memory()
    # Get CPU info - physical cores only (not hyperthreaded)
    cores = psutil.cpu_count(logical=False)
    # Get total CPU threads including hyperthreading
    threads = psutil.cpu_count(logical=True)

    # Print system specs, so I can include them in my report
    print("\n=== System Resources ===")
    print(f"Physical cores: {cores}")
    print(f"Logical processors: {threads}")
    print(f"Available RAM: {mem.available / 1e9:.1f}GB / {mem.total / 1e9:.1f}GB")

    # Return cores for default parallelism setting
    # Using max(1,cores) to handle weird edge case where cores is None
    return max(1, cores)


def save_results(results, args):
    """Save experiment results to a timestamped JSON file"""
    # Make sure we have a place to store results
    if not os.path.exists("results"):
        os.makedirs("results")

    # Add timestamp so we don't overwrite previous runs
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # Combine all the relevant info into one object
    # Including both results and parameters used
    full_results = {
        "parameters": {
            "parallelism": args.parallelism,
            "threshold": args.threshold,
            "mode": args.mode
        },
        "results": results,
        "timestamp": timestamp
    }

    # Write everything to a JSON file
    # Using indent=4 to make it human-readable
    filename = f"results/run_{timestamp}.json"
    with open(filename, "w") as f:
        json.dump(full_results, f, indent=4)

    print(f"Results saved to {filename}")


def main():
    # Check system resources and get core count
    cores = validate_environment()

    # Set up command line argument parser
    # Using ArgumentDefaultsHelpFormatter to show default values in help text
    parser = argparse.ArgumentParser(
        description="Flink Work-Stealing Benchmark",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    # Define all the possible parameters
    parser.add_argument("--parallelism", type=int, default=cores,
                        help="Number of parallel subtasks")
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD,
                        help="Base load-score threshold")
    parser.add_argument("--mode",
                        choices=["baseline", "worksteal", "compare", "all"],
                        required=True,
                        help="Which pipeline(s) to run")
    parser.add_argument("--save", action="store_true",
                        help="Save results to file")
    args = parser.parse_args()

    # Show what we're going to run
    print(f"\n=== Configuration ===")
    print(f"Parallelism: {args.parallelism}")
    print(f"Threshold: {args.threshold}")
    print(f"Mode: {args.mode}")

    # Initialize result variables
    baseline_res = None
    steal_res = None
    comparison_res = None

    # Run work-stealing implementation if requested
    if args.mode in ["worksteal", "all", "compare"]:
        print("\n=== Running Work-Stealing ===")
        env_w, t_env_w = pipeline_setup(args.parallelism)
        steal_res = work_stealing(env_w, t_env_w, threshold=args.threshold)

    # Run baseline implementation if requested
    if args.mode in ["baseline", "all", "compare"]:
        print("\n=== Running Baseline ===")
        env_b, t_env_b = pipeline_setup(args.parallelism)
        baseline_res = baseline_metrics(env_b, t_env_b)

    # Compare results if both implementations were run
    if args.mode in ["compare", "all"]:
        if baseline_res is None or steal_res is None:
            print("Error: must run both baseline and work-steal to compare.")
        else:
            comparison_res = compare_strategies(baseline_res, steal_res)

    # Save results to file if requested and we have comparison data
    if args.save and comparison_res:
        save_results({
            "baseline": baseline_res,
            "work_stealing": steal_res,
            "comparison": comparison_res
        }, args)


if __name__ == "__main__":
    main()