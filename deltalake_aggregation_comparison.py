#!/usr/bin/env python3
"""
Delta Lake Aggregation Performance Comparison Script

This script demonstrates three different approaches to perform aggregation
on Delta Lake data and compares their performance in terms of time and memory utilization.

The aggregation: Filter by study_code = 67953964MDD3005, then count records grouped by the _lot column, 
then sum the counts in Python.

Approaches:
1. LazyFrame with filter + groupby aggregation
2. DataFrame with filter + groupby aggregation  
3. DeltaTable with PyArrow filter + aggregation

This helps showcase streaming capabilities and aggregation performance with partition filtering.
"""

import time
import psutil
import os
import random
import json
import sys
import argparse
from typing import Tuple, Dict, Any, List, Callable
import polars as pl
import pandas as pd
from deltalake import DeltaTable
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path


class PerformanceMonitor:
    """Monitor memory and time usage during operations."""
    
    def __init__(self):
        self.process = psutil.Process(os.getpid())
        self.start_memory = None
        self.start_time = None
    
    def start(self):
        """Start monitoring."""
        self.start_memory = self.process.memory_info().rss / 1024 / 1024  # MB
        self.start_time = time.time()
    
    def stop(self) -> Tuple[float, float]:
        """Stop monitoring and return elapsed time and memory delta."""
        end_time = time.time()
        end_memory = self.process.memory_info().rss / 1024 / 1024  # MB
        
        elapsed_time = end_time - self.start_time
        memory_delta = end_memory - self.start_memory
        
        return elapsed_time, memory_delta


def approach_1_lazyframe_filter_aggregation(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 1: Use Polars LazyFrame with filter + groupby aggregation.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (total_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 1: LazyFrame with filter + groupby aggregation", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Read as LazyFrame, filter, and perform groupby aggregation
        lazy_df = pl.scan_delta(table_path)
        filtered_lazy = lazy_df.filter(pl.col("study_code") == study_code)
        aggregated_lazy = filtered_lazy.group_by("_lot").agg(pl.count().alias("count"))
        
        # Collect the result
        result_df = aggregated_lazy.collect()
        
        # Sum up the counts in Python
        total_count = result_df["count"].sum()
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Total records: {total_count:,}", file=sys.stderr)
        print(f"   📊 Unique lots: {len(result_df):,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return total_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def approach_2_dataframe_filter_aggregation(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 2: Use Polars DataFrame with filter + groupby aggregation.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (total_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 2: DataFrame with filter + groupby aggregation", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Read entire table as DataFrame
        df = pl.read_delta(table_path)
        
        # Apply filter
        filtered_df = df.filter(pl.col("study_code") == study_code)
        
        # Perform groupby aggregation
        aggregated_df = filtered_df.group_by("_lot").agg(pl.count().alias("count"))
        
        # Sum up the counts in Python
        total_count = aggregated_df["count"].sum()
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Total records: {total_count:,}", file=sys.stderr)
        print(f"   📊 Unique lots: {len(aggregated_df):,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return total_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def approach_3_deltatable_filter_aggregation(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 3: Use DeltaTable with PyArrow filter + aggregation.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (total_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 3: DeltaTable with PyArrow filter + aggregation", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Open DeltaTable
        delta_table = DeltaTable(table_path)
        
        # Use PyArrow to read with partition filtering
        pyarrow_table = delta_table.to_pyarrow_table(
            filters=[("study_code", "=", study_code)]
        )
        
        # Convert to Polars DataFrame for aggregation
        df = pl.from_arrow(pyarrow_table)
        
        # Perform groupby aggregation
        aggregated_df = df.group_by("_lot").agg(pl.count().alias("count"))
        
        # Sum up the counts in Python
        total_count = aggregated_df["count"].sum()
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Total records: {total_count:,}", file=sys.stderr)
        print(f"   📊 Unique lots: {len(aggregated_df):,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return total_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def print_comparison_table(results: Dict[str, Tuple[int, float, float]]):
    """Print a formatted comparison table."""
    print("\n" + "="*80, file=sys.stderr)
    print("📊 FILTER + AGGREGATION PERFORMANCE COMPARISON RESULTS", file=sys.stderr)
    print("="*80, file=sys.stderr)
    
    # Header
    print(f"{'Approach':<45} {'Total Records':<15} {'Time (s)':<12} {'Memory (MB)':<15}", file=sys.stderr)
    print("-" * 90, file=sys.stderr)
    
    # Results
    for approach, (total_count, time_val, memory_val) in results.items():
        print(f"{approach:<45} {total_count:>13,} {time_val:>10.3f} {memory_val:>12.2f}", file=sys.stderr)
    
    # Find best performers
    fastest_time = min(results.values(), key=lambda x: x[1])[1]
    lowest_memory = min(results.values(), key=lambda x: x[2])[2]
    
    print("-" * 90, file=sys.stderr)
    print("🏆 BEST PERFORMERS:", file=sys.stderr)
    
    for approach, (total_count, time_val, memory_val) in results.items():
        if time_val == fastest_time:
            print(f"   ⚡ Fastest: {approach}", file=sys.stderr)
        if memory_val == lowest_memory:
            print(f"   💾 Most Memory Efficient: {approach}", file=sys.stderr)


def main():
    """Main function to run the filter + aggregation performance comparison."""
    parser = argparse.ArgumentParser(description="Compare Delta Lake filter + aggregation performance approaches")
    parser.add_argument("table_path", help="Path to the Delta Lake table")
    parser.add_argument("--study-code", default="67953964MDD3005", help="Study code to filter by (default: 67953964MDD3005)")
    parser.add_argument("--quiet", "-q", action="store_true", help="Suppress progress output")
    
    args = parser.parse_args()
    
    table_path = args.table_path
    study_code = args.study_code
    
    if not args.quiet:
        print("🚀 Delta Lake Filter + Aggregation Performance Comparison", file=sys.stderr)
        print("="*65, file=sys.stderr)
        print(f"📁 Table path: {table_path}", file=sys.stderr)
        print(f"🎯 Filter: study_code = {study_code}", file=sys.stderr)
        print("📊 Aggregation: Count records grouped by _lot column", file=sys.stderr)
        print(file=sys.stderr)
    
    # Define approaches with their names and functions
    approaches = [
        ("1. LazyFrame + Filter + GroupBy", approach_1_lazyframe_filter_aggregation),
        ("2. DataFrame + Filter + GroupBy", approach_2_dataframe_filter_aggregation),
        ("3. DeltaTable + Filter + GroupBy", approach_3_deltatable_filter_aggregation)
    ]
    
    # Shuffle approaches to run in random order
    random.shuffle(approaches)
    
    if not args.quiet:
        print("🎲 Running approaches in random order:", file=sys.stderr)
        for i, (name, _) in enumerate(approaches, 1):
            print(f"   {i}. {name}", file=sys.stderr)
        print(file=sys.stderr)
    
    # Run all approaches in random order
    results = {}
    
    try:
        for approach_name, approach_func in approaches:
            results[approach_name] = approach_func(table_path, study_code)
            if not args.quiet:
                print(file=sys.stderr)
        
        # Print comparison
        if not args.quiet:
            print_comparison_table(results)
            
            # Additional insights
            print("\n💡 INSIGHTS:", file=sys.stderr)
            print("   • LazyFrame: Best for streaming large datasets with lazy evaluation", file=sys.stderr)
            print("   • DataFrame: Loads all data into memory, then filters and aggregates", file=sys.stderr)
            print("   • DeltaTable: Leverages partition pruning + PyArrow optimizations", file=sys.stderr)
            print("   • Filter + GroupBy showcases streaming vs. in-memory processing", file=sys.stderr)
        
        # Output structured data to stdout for parsing
        output_data = {
            "table_path": table_path,
            "study_code": study_code,
            "aggregation_type": "filter_and_count_by_lot",
            "execution_order": [name for name, _ in approaches],
            "results": {}
        }
        
        for approach_name, (total_count, time_val, memory_val) in results.items():
            output_data["results"][approach_name] = {
                "total_records": total_count,
                "time_seconds": time_val,
                "memory_mb": memory_val
            }
        
        # Output JSON to stdout
        print(json.dumps(output_data, indent=2))
        
    except KeyboardInterrupt:
        print("\n⏹️  Operation cancelled by user.", file=sys.stderr)
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
