import os

# Path to dataset
CSV_PATH = os.path.expanduser("~/Desktop/532_final_project/datasets/taxi_data.csv")

# Work-stealing defaults
DEFAULT_THRESHOLD = 120.0
RARE_FILTER_INTERVAL = 200_000

# New configuration parameters for adaptive thresholding
ENABLE_ADAPTIVE_THRESHOLD = True
# Number of records to sample for threshold calculation
SAMPLING_SIZE = 10000
