import psutil
from pyflink.datastream.functions import FilterFunction

# List to keep track of all CPU measurements during execution
cpu_samples = []


def log_cpu_utilization():
    """Sample and print system-wide CPU usage over 0.5s."""
    # Get current CPU usage with a small delay to get accurate reading
    cpu = psutil.cpu_percent(interval=0.5)
    # Store the value so we can calculate average later
    cpu_samples.append(cpu)
    # Print current CPU usage to console for monitoring
    print(f"[Resource] CPU: {cpu:.1f}%")
    return cpu


def average_cpu_utilization() -> float:
    """Return average recorded CPU usage (%)."""
    # Calculate the mean of all CPU readings, handle empty list case
    return sum(cpu_samples) / len(cpu_samples) if cpu_samples else 0.0


class RareFilter(FilterFunction):
    """Only let every Nth record through to .print() to limit console I/O."""

    def __init__(self, interval: int):
        # How many records to skip between outputs
        self.interval = interval
        # Running counter of records seen
        self.count = 0

    def filter(self, value):
        # Increment counter for each record
        self.count += 1
        # Only return True for every Nth record (when count is divisible by interval)
        # This prevents flooding the console with output
        return (self.count % self.interval) == 0