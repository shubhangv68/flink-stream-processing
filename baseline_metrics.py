from datetime import datetime
import math
import time
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import MapFunction
from metrics_utils import log_cpu_utilization, average_cpu_utilization, RareFilter
from config import CSV_PATH, RARE_FILTER_INTERVAL


def baseline_metrics(env, t_env):
    # Count total records in file first to calculate accurate throughput later
    with open(CSV_PATH) as f:
        total = sum(1 for _ in f) - 1  # Subtract 1 for header row

    class InefficientCounter(MapFunction):
        def __init__(self):
            self.count = 0  # Initialize record counter
            self.start = datetime.now()  # Track start time for throughput calculation
            # This list will store previous calculations and grow over time
            # Using this to mimic memory usage patterns of real analytics
            self.last_values = []
            self.max_cache = 1000  # Limit cache size to avoid OOM errors

        def map(self, value):
            self.count += 1

            # Process each record with some heavy computation
            # This is my baseline implementation that does real work but isn't optimized
            try:
                # Parse the fare and miles fields from the record
                fare = float(value[6])
                miles = float(value[5])

                # Initialize result accumulator
                result = 0

                # Make calculation complexity proportional to fare*miles
                # This creates a skewed workload where some records take much longer
                # than others (just like in real analytics)
                calculation_iterations = min(200, int((fare * miles) / 10)) + 50

                # Do some CPU-intensive math operations
                # Using trig functions because they're computationally expensive
                for i in range(calculation_iterations):
                    result += math.sin(fare * i) * math.cos(miles * i) / (i + 1)

                # Store result in our running list of values
                # Clear periodically to avoid running out of memory
                if len(self.last_values) < self.max_cache:
                    self.last_values.append(result)
                else:
                    # Just keep the new value and discard old ones
                    self.last_values = [result]

                # Add a tiny delay for "expensive" records
                # This makes high-value rides take even longer to process
                if fare * miles > 120:
                    time.sleep(0.001)  # Only 1ms but adds up over millions of records!

            except Exception as e:
                # Skip any records with parsing problems
                # Could log errors here but keeping it simple
                pass

            # Print progress and metrics every 10k records
            if self.count % 10_000 == 0:
                elapsed = (datetime.now() - self.start).total_seconds()
                tp = self.count / elapsed
                print(f"[Baseline] {self.count} recs @ {tp:.2f} r/s")
                log_cpu_utilization()

            return value

    # Build the Flink pipeline with some inefficiencies
    # Using both shuffle and rebalance is redundant but common mistake
    t_env.to_data_stream(t_env.from_path("taxi_trips")) \
        .shuffle() \
        .rebalance() \
        .map(InefficientCounter(), output_type=Types.STRING()) \
        .filter(RareFilter(RARE_FILTER_INTERVAL)) \
        .print()

    # Run the pipeline and measure total execution time
    start = datetime.now()
    env.execute("Baseline Metrics")
    end = datetime.now()

    # Get final CPU reading
    log_cpu_utilization()

    # Calculate performance metrics
    runtime = (end - start).total_seconds()
    tp = total / runtime  # Overall throughput
    cpu = average_cpu_utilization()

    # Print summary stats
    print(f"[Summary] Baseline runtime: {runtime:.2f} s")
    print(f"[Summary] Baseline throughput: {tp:.2f} r/s")
    print(f"[Summary] Resource Efficiency Ratio: {tp / cpu:.1f}")

    # Return metrics as tuple for comparison
    return runtime, tp, tp / cpu
