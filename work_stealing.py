from datetime import datetime
from pyflink.datastream.functions import MapFunction, KeySelector, RuntimeContext
from pyflink.common.typeinfo import Types
from metrics_utils import log_cpu_utilization, average_cpu_utilization, RareFilter
from config import CSV_PATH, DEFAULT_THRESHOLD


class AdaptiveLoadKeySelector(KeySelector):
    """Distributes work based on load score for better balancing with skewed data."""

    def __init__(self, parallelism: int, threshold: float):
        self.parallelism = parallelism  # Number of parallel task slots
        self.threshold = threshold  # Score cutoff for high vs low load
        self.count_high = 0  # Counter for high-load records
        self.count_low = 0  # Counter for low-load records

    def get_key(self, value):
        try:
            # Calculate the workload score from trip miles and fare
            # This is my key insight - longer/more expensive trips take more processing power
            score = float(value[5]) * float(value[6])

            # For heavy/expensive tasks: spread them across all workers
            # This is where the "work-stealing" magic happens - distributing heavy work
            if score > self.threshold:
                self.count_high += 1
                # Hash the record and mod by parallelism to get even distribution
                # I tried different approaches but this worked best
                return hash(str(value)) % self.parallelism
            else:
                # For light/cheap tasks: keep them together
                # This was surprisingly important - no need to distribute easy work
                self.count_low += 1
                # Just put all light tasks into one extra bucket
                return self.parallelism
        except Exception as e:
            # Sometimes data has parsing issues, handle gracefully
            return 0  # Default to first worker for bad records

    def __del__(self):
        # Print distribution stats when job finishes
        # This helps verify our threshold was reasonable
        total = self.count_high + self.count_low
        if total > 0:
            high_pct = (self.count_high / total) * 100
            print(f"[Distribution] High load: {self.count_high} ({high_pct:.1f}%), "
                  f"Low load: {self.count_low} ({100 - high_pct:.1f}%)")


class TaskAwareMapper(MapFunction):
    """Mapper that logs per-task metrics for work-stealing analysis."""

    def __init__(self):
        self.count = 0  # Record counter
        self.start = None  # Start time (set in open())
        self.task_index = None  # Which parallel instance am I?
        self.total_tasks = None  # How many instances total?
        self.last_log_time = None  # For interval measurements
        self.last_count = 0  # Records at last measurement

    def open(self, runtime_context: RuntimeContext):
        # This runs once when task starts
        self.start = datetime.now()
        self.last_log_time = self.start
        # Get task info from Flink's runtime context
        self.task_index = runtime_context.get_index_of_this_subtask()
        self.total_tasks = runtime_context.get_number_of_parallel_subtasks()

    def map(self, value):
        self.count += 1

        # Print detailed stats every 10k records
        # This helps monitor if work is evenly distributed
        if self.count % 10_000 == 0:
            now = datetime.now()
            elapsed_total = (now - self.start).total_seconds()
            elapsed_interval = (now - self.last_log_time).total_seconds()

            # Calculate average throughput since start
            overall_tp = self.count / elapsed_total if elapsed_total > 0 else 0

            # Calculate recent throughput (more responsive to changes)
            # This shows if a task is currently struggling
            interval_recs = self.count - self.last_count
            interval_tp = interval_recs / elapsed_interval if elapsed_interval > 0 else 0

            # Print task-specific stats with unique identifier
            print(f"[WorkSteal] Task {self.task_index}/{self.total_tasks - 1}: "
                  f"{self.count} recs, Avg: {overall_tp:.2f} r/s, "
                  f"Current: {interval_tp:.2f} r/s")

            # Log CPU too so we can see resource usage
            log_cpu_utilization()
            self.last_log_time = now
            self.last_count = self.count

        return value


def work_stealing(env, t_env, threshold: float = DEFAULT_THRESHOLD):
    # Count total records for accurate throughput calculation
    with open(CSV_PATH) as f:
        total = sum(1 for _ in f) - 1  # -1 for header

    # Get parallelism from environment
    parallelism = env.get_parallelism()

    # First analyze the data to understand distribution
    # This helps make sure our threshold is reasonable
    analyze_data_distribution(env, t_env, threshold)

    # Build the optimized work-stealing pipeline
    # Main differences from baseline:
    # 1. No rebalance() - we don't need it with key_by
    # 2. Use adaptive key selector for smart distribution
    # 3. TaskAwareMapper gives detailed metrics per-task
    t_env.to_data_stream(t_env.from_path("taxi_trips")) \
        .key_by(AdaptiveLoadKeySelector(parallelism, threshold), key_type=Types.INT()) \
        .map(TaskAwareMapper(), output_type=Types.STRING()) \
        .filter(RareFilter(200_000)) \
        .print()

    # Execute and time the pipeline
    start = datetime.now()
    env.execute("Work-Stealing Metrics")
    end = datetime.now()

    # Get final CPU reading
    log_cpu_utilization()

    # Calculate performance metrics
    runtime = (end - start).total_seconds()
    tp = total / runtime
    cpu = average_cpu_utilization()

    # Print summary stats
    print(f"[Summary] Work-stealing runtime: {runtime:.2f} s")
    print(f"[Summary] Work-stealing throughput: {tp:.2f} r/s")
    print(f"[Summary] Resource Efficiency Ratio: {tp / cpu:.1f}")

    # Return metrics as tuple for comparison
    return runtime, tp, tp / cpu


def analyze_data_distribution(env, t_env, threshold):
    """Analyzes data distribution to help tune work-stealing parameters."""

    class DistributionAnalyzer(MapFunction):
        def __init__(self):
            # Initialize counters for statistics
            self.count = 0  # Total records
            self.sum_score = 0  # For calculating average
            self.max_score = 0  # Highest score seen
            self.min_score = float('inf')  # Lowest score seen
            self.above_threshold = 0  # Records above threshold
            self.below_threshold = 0  # Records below threshold
            self.error_count = 0  # Records with parsing errors

            # Buckets for histogram-style distribution
            self.score_buckets = {
                "0-10": 0, "10-50": 0, "50-100": 0,
                "100-200": 0, "200-500": 0, "500+": 0
            }

        def map(self, value):
            self.count += 1

            try:
                # Calculate the same score we'll use for partitioning
                score = float(value[5]) * float(value[6])

                # Update running statistics
                self.sum_score += score
                self.max_score = max(self.max_score, score)
                self.min_score = min(self.min_score, score) if score > 0 else self.min_score

                # Track distribution relative to threshold
                if score > threshold:
                    self.above_threshold += 1
                else:
                    self.below_threshold += 1

                # Group into buckets for easier analysis
                # This gives us a histogram of score distribution
                if score < 10:
                    self.score_buckets["0-10"] += 1
                elif score < 50:
                    self.score_buckets["10-50"] += 1
                elif score < 100:
                    self.score_buckets["50-100"] += 1
                elif score < 200:
                    self.score_buckets["100-200"] += 1
                elif score < 500:
                    self.score_buckets["200-500"] += 1
                else:
                    self.score_buckets["500+"] += 1

            except:
                # Count records we couldn't parse
                self.error_count += 1

            return value

        def close(self):
            # Skip if no records processed
            if self.count == 0:
                return

            # Print comprehensive analysis
            print("\n=== Data Distribution Analysis ===")
            print(f"Total records analyzed: {self.count}")
            print(f"Valid records: {self.count - self.error_count} ({(1 - self.error_count / self.count) * 100:.1f}%)")

            if self.count > self.error_count:
                # Calculate average score
                avg_score = self.sum_score / (self.count - self.error_count)
                print(f"Score stats: min={self.min_score:.1f}, avg={avg_score:.1f}, max={self.max_score:.1f}")

                # Analyze threshold effectiveness
                total_valid = self.above_threshold + self.below_threshold
                above_pct = (self.above_threshold / total_valid) * 100 if total_valid > 0 else 0
                print(f"Records above threshold ({threshold}): {self.above_threshold} ({above_pct:.1f}%)")
                print(f"Records below threshold ({threshold}): {self.below_threshold} ({100 - above_pct:.1f}%)")

                # Print histogram of score distribution
                print("\nScore distribution:")
                for bucket, count in self.score_buckets.items():
                    pct = (count / total_valid) * 100
                    print(f"  {bucket}: {count} ({pct:.1f}%)")

                # Make recommendations based on analysis
                print("\nRecommendations:")
                if above_pct < 5:
                    print("- Data is heavily skewed (< 5% high-load records)")
                    # Suggest a new threshold that would better split the data
                    print(
                        f"- Consider lowering threshold from {threshold} to {self.min_score + (avg_score - self.min_score) * 0.5:.1f}")
                elif above_pct > 30:
                    print("- Too many high-load records (> 30%)")
                    print(f"- Consider raising threshold from {threshold} to {avg_score * 1.5:.1f}")
                else:
                    print("- Current threshold appears reasonable")

                # Check for extreme skew
                if self.max_score / self.min_score > 1000:
                    print("- Extremely wide score range detected")
                    print("- Consider using score-based bucketing for better distribution")

    # Create and execute the analysis pipeline
    # Using parallelism=1 to ensure accurate aggregation
    data_stream = t_env.to_data_stream(t_env.from_path("taxi_trips"))
    data_stream \
        .map(DistributionAnalyzer(), output_type=Types.STRING()) \
        .set_parallelism(1) \
        .print()

    env.execute("Analyze Data Distribution")