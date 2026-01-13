import matplotlib.pyplot as plt
import numpy as np


def compare_strategies(baseline, steal):
    """Compare performance between baseline and work-stealing implementations"""
    # Unpack the metrics from each implementation's results
    b_rt, b_tp, b_cpu = baseline  # runtime, throughput, resource efficiency
    w_rt, w_tp, w_cpu = steal

    # Print a nice summary of the raw numbers
    print("\nFinal Comparison:")
    print(f"Baseline   → runtime {b_rt:.2f}s, tp {b_tp:.2f}r/s, cpu {b_cpu:.1f}%")
    print(f"WorkSteal  → runtime {w_rt:.2f}s, tp {w_tp:.2f}r/s, cpu {w_cpu:.1f}%")

    # Calculate the percentage improvements
    # For runtime, lower is better so we subtract from 1
    runtime_change = (1 - w_rt / b_rt) * 100
    # For throughput, higher is better so we divide and subtract 1
    throughput_change = (w_tp / b_tp - 1) * 100
    # For resource efficiency, also higher is better
    cpu_change = (w_cpu / b_cpu - 1) * 100

    # Calculate efficiency as throughput per CPU usage
    # Handle division by zero just in case
    b_efficiency = b_tp / b_cpu if b_cpu > 0 else 0
    w_efficiency = w_tp / w_cpu if w_cpu > 0 else 0
    efficiency_change = (w_efficiency / b_efficiency - 1) * 100 if b_efficiency > 0 else 0

    # Print the percentage changes (delta symbol looks cool in the output)
    print(f"Runtime Δ       : {runtime_change:.2f}%")
    print(f"Throughput Δ    : {throughput_change:.2f}%")
    print(f"Resource Efficiency Δ     : {cpu_change:.2f}%")

    # Helper function to format the text labels on the bars
    def format_label(value, is_percent=False):
        if is_percent:
            return f"{value:.1f}%"
        return f"{value:.2f}"

    # Create the runtime comparison chart
    plt.figure(figsize=(10, 6))  # Make it a good size for the report
    bars = plt.bar(['Baseline', 'WorkSteal'], [b_rt, w_rt])
    plt.ylabel('Seconds')
    plt.title('Runtime Comparison')

    # Add value labels on top of each bar
    for bar in bars:
        height = bar.get_height()
        plt.text(bar.get_x() + bar.get_width() / 2., height,
                 format_label(height), ha='center', va='bottom')

    plt.tight_layout()  # Adjust spacing to make sure labels fit
    plt.savefig('runtime_comparison.png')  # Save for the report

    # Create the throughput comparison chart
    plt.figure(figsize=(10, 6))
    bars = plt.bar(['Baseline', 'WorkSteal'], [b_tp, w_tp])
    plt.ylabel('Records/sec')
    plt.title('Throughput Comparison')

    # Add value labels on top of each bar
    for bar in bars:
        height = bar.get_height()
        plt.text(bar.get_x() + bar.get_width() / 2., height,
                 format_label(height), ha='center', va='bottom')

    plt.tight_layout()
    plt.savefig('throughput_comparison.png')

    # Create the resource efficiency comparison chart
    plt.figure(figsize=(10, 6))
    bars = plt.bar(['Baseline', 'WorkSteal'], [b_cpu, w_cpu])
    plt.ylabel('Resource Efficiency Ratio')
    plt.title('Efficiency Comparison')

    # Add value labels on top of each bar
    for bar in bars:
        height = bar.get_height()
        plt.text(bar.get_x() + bar.get_width() / 2., height,
                 format_label(height, True), ha='center', va='bottom')

    plt.tight_layout()
    plt.savefig('res_comparison.png')

    # I was planning to make another chart for efficiency
    # but decided to keep it simple with just 3 charts
    # Keeping the code commented out in case I want to add it later
    # plt.figure(figsize=(10, 6))
    # bars = plt.bar(['Baseline', 'WorkSteal'], [b_efficiency, w_efficiency])
    # plt.ylabel('Throughput per CPU %')
    # plt.title('Efficiency Comparison')
    #
    # # Add labels on bars
    # for bar in bars:
    #     height = bar.get_height()
    #     plt.text(bar.get_x() + bar.get_width() / 2., height,
    #              format_label(height), ha='center', va='bottom')
    #
    # plt.tight_layout()
    # plt.savefig('efficiency_comparison.png')
    #
    # print("Saved: runtime_comparison.png, throughput_comparison.png, cpu_comparison.png, efficiency_comparison.png")

    # Return all the calculated metrics as a dictionary
    # This will be saved to JSON if --save flag is used
    return {
        "runtime_change": runtime_change,
        "throughput_change": throughput_change,
        "cpu_change": cpu_change,
        "efficiency_change": efficiency_change
    }
