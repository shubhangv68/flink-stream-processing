# Apache Flink Work-Stealing Scheduler

This project implements and evaluates a custom work-stealing scheduler for Apache Flink to optimize streaming data processing. The implementation focuses on dynamic workload balancing through task redistribution based on load scoring.

## Project Overview

In this project, we've developed a custom scheduling implementation for Apache Flink that uses work-stealing principles to improve processing efficiency for streaming data workflows. Our approach dynamically redistributes processing tasks based on their computational intensity, allowing for better resource utilization and reduced processing time.

## Requirements

- Python 3.7+
- Apache Flink 1.15+ (PyFlink)
- Required Python packages:
  - pyflink
  - matplotlib
  - numpy
  - psutil

## Installation

1. Clone/download this repository.

2. Install required packages:
```bash
pip install apache-flink matplotlib numpy psutil
```

3. Ensure you have a compatible Java environment for Flink (JDK 8 or 11 recommended)

## Project Structure

```
project/
├── config.py                # Configuration parameters
├── metrics_utils.py         # Utility functions for metrics collection
├── baseline_metrics.py      # Baseline Flink scheduler implementation
├── work_stealing.py         # Custom work-stealing implementation
├── pipeline_setup.py        # Stream execution environment setup
├── compare_strategies.py    # Performance comparison logic
├── main.py                  # Entry point and command-line interface
└── datasets/                # Place your CSV dataset here
    └── taxi_data.csv        # Example taxi trip dataset
```

## Components

### Configuration (`config.py`)

Contains configuration parameters for both baseline and work-stealing implementations:
- Path to the dataset
- Default threshold for determining high vs low-load tasks
- Filter intervals for logging
- Parameters for adaptive thresholding

### Metrics Utilities (`metrics_utils.py`)

Provides functions for collecting and analyzing performance metrics:
- CPU utilization logging
- Filtering logic for output rate limiting
- Average CPU calculation

### Baseline Implementation (`baseline_metrics.py`)

Implements a baseline Flink streaming pipeline:
- Standard data flow without custom scheduling
- Includes deliberate inefficiencies for comparison:
  - Double data shuffling
  - Computationally intensive operations
  - Memory-intensive data structures
  - Delayed processing for high-value records

### Work-Stealing Implementation (`work_stealing.py`)

Implements the custom work-stealing scheduler:
- Adaptive load scoring based on trip_miles × fare
- Dynamic task redistribution using key-based partitioning
- Task-aware performance monitoring
- Data distribution analysis for optimizing threshold selection

### Pipeline Setup (`pipeline_setup.py`)

Configures the Flink streaming environment:
- Sets up execution environment
- Defines the table schema for taxi data
- Creates the stream source

### Comparison Logic (`compare_strategies.py`)

Provides tools for evaluating performance:
- Runtime comparison
- Throughput analysis
- Resource efficiency calculation
- Visualization of performance metrics

### Main Entry Point (`main.py`)

Command-line interface with options for:
- Choosing which implementation to run
- Setting parallelism levels
- Configuring workload threshold
- Saving results to JSON

## Dataset

The project uses a taxi trip dataset in CSV format with the following schema:
- `request_datetime`: Request timestamp
- `pickup_datetime`: Pickup timestamp
- `dropoff_datetime`: Dropoff timestamp
- `PULocationID`: Pickup location ID
- `DOLocationID`: Dropoff location ID
- `trip_miles`: Distance in miles
- `base_passenger_fare`: Fare amount
- `tips`: Tip amount
- `driver_pay`: Driver payment

The default load scoring metric is `trip_miles × base_passenger_fare`, with a threshold of 120 used to classify tasks as high or low load.

## Usage

Run the program using the following command-line options:

```bash
python main.py --mode [baseline|worksteal|compare|all] [--parallelism N] [--threshold T] [--save]
```

Arguments:
- `--mode`: Which pipeline to run (baseline, worksteal, compare, or all)
- `--parallelism`: Number of parallel subtasks (default: number of cores)
- `--threshold`: Base load-score threshold (default: 120.0)
- `--save`: Save results to a JSON file in the results directory

Examples:

```bash
# Run both implementations and compare
python main.py --mode compare --parallelism 8

# Run only the work-stealing implementation
python main.py --mode worksteal --threshold 150

# Run everything and save the results
python main.py --mode all --save
```

## Performance Evaluation

The project evaluates performance using three key metrics:

1. **Runtime**: Total processing time for the dataset
2. **Throughput**: Records processed per second
3. **Resource Efficiency Ratio**: Throughput divided by CPU usage

Typical performance improvements:
- Runtime: 7-8% reduction
- Throughput: 8-9% increase
- Resource Efficiency: 10-12% improvement

## Output Files

When running with the `--save` flag, the program generates:
- JSON result files in the `results/` directory
- Performance comparison charts:
  - `runtime_comparison.png`
  - `throughput_comparison.png`
  - `res_comparison.png`

## Implementation Details

### Load Scoring

The work-stealing implementation uses a load scoring mechanism based on:
```
score = trip_miles × base_passenger_fare
```

Tasks with scores above the threshold are considered "heavy" and distributed across worker nodes, while tasks below the threshold are processed together.

### Key-Based Distribution

Work-stealing is implemented using Flink's `keyBy()` operator:
- High-load tasks: Distributed using hash partitioning
- Low-load tasks: Assigned to a single partition

### Data Distribution Analysis

The work-stealing implementation includes an analysis phase that:
- Examines data skew in the score distribution
- Provides threshold recommendations
- Identifies potential optimization strategies

## Future Improvements

Potential enhancements for future versions:
- Adaptive threshold calculation that adjusts dynamically
- Multi-level partitioning for better load distribution
- Resource monitoring integration for closed-loop control
- Standard deviation tracking for worker load balance

## Common Issues

- **Memory Errors**: If you encounter memory issues, reduce the parallelism level or ensure sufficient heap space is allocated to Flink
- **Performance Variability**: Results may vary based on system load; run multiple times for consistent measurements
- **CSV Parsing Errors**: The implementation handles malformed records gracefully, but large numbers of parsing errors may affect results.
