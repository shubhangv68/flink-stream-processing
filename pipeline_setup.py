from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment
import os
from config import CSV_PATH


def pipeline_setup(parallelism: int):
    """
    Sets up the Flink execution environment and creates a table from the CSV file.

    Args:
        parallelism: Number of parallel task slots to use

    Returns:
        Tuple of (StreamExecutionEnvironment, StreamTableEnvironment)
    """
    # Create the basic Flink execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    # Set parallelism based on input parameter (usually # of cores)
    env.set_parallelism(parallelism)
    # Create table environment on top of stream environment
    t_env = StreamTableEnvironment.create(env)

    # Make sure the data file actually exists before trying to read it
    # This prevents cryptic Flink errors later
    if not os.path.exists(CSV_PATH):
        raise FileNotFoundError(f"CSV file not found: {CSV_PATH}")

    # Define the table schema and connection to CSV
    # Using SQL is more concise than the Table API for this
    t_env.execute_sql(f"""
       CREATE TABLE taxi_trips (
           request_datetime    STRING,    -- When the ride was requested
           pickup_datetime     STRING,    -- When passenger was picked up
           dropoff_datetime    STRING,    -- When passenger was dropped off
           PULocationID        INT,       -- Pickup location ID
           DOLocationID        INT,       -- Dropoff location ID 
           trip_miles          DOUBLE,    -- Distance in miles (used for load score)
           base_passenger_fare DOUBLE,    -- Fare amount (used for load score)
           tips                DOUBLE,    -- Tip amount
           driver_pay          DOUBLE     -- Total driver payment
       ) WITH (
           'connector' = 'filesystem',    -- Using filesystem connector
           'path' = 'file://{CSV_PATH}',  -- Path to the CSV file
           'format' = 'csv',              -- File format
           'csv.field-delimiter' = ',',   -- Column separator
           'csv.ignore-parse-errors' = 'true',  -- Skip bad records
           'csv.null-literal' = ''        -- Empty string is treated as NULL
       )
   """)

    # Print confirmation of successful setup
    print(f"Flink table created from CSV: {CSV_PATH} (parallelism={parallelism})")
    return env, t_env