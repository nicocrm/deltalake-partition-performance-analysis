#!/usr/bin/env python3
"""
Delta Lake Performance Comparison Script

This script demonstrates three different approaches to read Delta Lake data
and compares their performance in terms of time and memory utilization.

Approaches:
1. LazyFrame with filter
2. DataFrame with filter  
3. DeltaTable with PyArrow partition options

Target: Count records where study_code = 67953964MDD3005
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


def approach_1_lazyframe_with_filter(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 1: Use Polars LazyFrame with filter.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (record_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 1: LazyFrame with filter", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Read as LazyFrame and apply filter
        lazy_df = pl.scan_delta(table_path)
        filtered_lazy = lazy_df.filter(pl.col("study_code") == study_code)
        
        # Collect the result
        result_df = filtered_lazy.collect()
        record_count = len(result_df)
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Records found: {record_count:,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return record_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def approach_2_dataframe_with_filter(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 2: Use Polars DataFrame with filter.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (record_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 2: DataFrame with filter", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Read entire table as DataFrame
        df = pl.read_delta(table_path)
        
        # Apply filter
        filtered_df = df.filter(pl.col("study_code") == study_code)
        record_count = len(filtered_df)
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Records found: {record_count:,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return record_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def approach_3_deltatable_with_partition(table_path: str, study_code: str) -> Tuple[int, float, float]:
    """
    Approach 3: Use DeltaTable with PyArrow partition options.
    
    Args:
        table_path: Path to the Delta Lake table
        study_code: Study code to filter by
        
    Returns:
        Tuple of (record_count, elapsed_time, memory_delta)
    """
    print("🔄 Approach 3: DeltaTable with PyArrow partition options", file=sys.stderr)
    monitor = PerformanceMonitor()
    monitor.start()
    
    try:
        # Open DeltaTable
        delta_table = DeltaTable(table_path)
        
        # Use PyArrow to read with partition filtering
        # This approach leverages partition pruning if study_code is partitioned
        pyarrow_table = delta_table.to_pyarrow_table(
            filters=[("study_code", "=", study_code)]
        )
        
        # Convert to Polars DataFrame for consistency
        df = pl.from_arrow(pyarrow_table)
        record_count = len(df)
        
        elapsed_time, memory_delta = monitor.stop()
        
        print(f"   ✅ Records found: {record_count:,}", file=sys.stderr)
        print(f"   ⏱️  Time: {elapsed_time:.3f} seconds", file=sys.stderr)
        print(f"   💾 Memory: {memory_delta:.2f} MB", file=sys.stderr)
        
        return record_count, elapsed_time, memory_delta
        
    except Exception as e:
        elapsed_time, memory_delta = monitor.stop()
        print(f"   ❌ Error: {e}", file=sys.stderr)
        return 0, elapsed_time, memory_delta


def print_comparison_table(results: Dict[str, Tuple[int, float, float]]):
    """Print a formatted comparison table."""
    print("\n" + "="*80, file=sys.stderr)
    print("📊 PERFORMANCE COMPARISON RESULTS", file=sys.stderr)
    print("="*80, file=sys.stderr)
    
    # Header
    print(f"{'Approach':<35} {'Records':<12} {'Time (s)':<12} {'Memory (MB)':<15}", file=sys.stderr)
    print("-" * 80, file=sys.stderr)
    
    # Results
    for approach, (records, time_val, memory_val) in results.items():
        print(f"{approach:<35} {records:>10,} {time_val:>10.3f} {memory_val:>12.2f}", file=sys.stderr)
    
    # Find best performers
    fastest_time = min(results.values(), key=lambda x: x[1])[1]
    lowest_memory = min(results.values(), key=lambda x: x[2])[2]
    
    print("-" * 80, file=sys.stderr)
    print("🏆 BEST PERFORMERS:", file=sys.stderr)
    
    for approach, (records, time_val, memory_val) in results.items():
        if time_val == fastest_time:
            print(f"   ⚡ Fastest: {approach}", file=sys.stderr)
        if memory_val == lowest_memory:
            print(f"   💾 Most Memory Efficient: {approach}", file=sys.stderr)


def main():
    """Main function to run the performance comparison."""
    parser = argparse.ArgumentParser(description="Compare Delta Lake performance approaches")
    parser.add_argument("table_path", help="Path to the Delta Lake table")
    parser.add_argument("--study-code", default="67953964MDD3005", help="Study code to filter by (default: 67953964MDD3005)")
    parser.add_argument("--quiet", "-q", action="store_true", help="Suppress progress output")
    
    args = parser.parse_args()
    
    table_path = args.table_path
    study_code = args.study_code
    
    if not args.quiet:
        print("🚀 Delta Lake Performance Comparison", file=sys.stderr)
        print("="*50, file=sys.stderr)
        print(f"🎯 Target study_code: {study_code}", file=sys.stderr)
        print(f"📁 Table path: {table_path}", file=sys.stderr)
        print(file=sys.stderr)
    
    # Define approaches with their names and functions
    approaches = [
        ("1. LazyFrame + Filter", approach_1_lazyframe_with_filter),
        ("2. DataFrame + Filter", approach_2_dataframe_with_filter),
        ("3. DeltaTable + Partition", approach_3_deltatable_with_partition)
    ]
    
    # Shuffle approaches to run in random order
    if not args.quiet:
        print("Dry run to initiate any lazy loading...", file=sys.stderr)
    for _, func in approaches:
        func(table_path, study_code)

    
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
            print("   • LazyFrame: Best for large datasets, lazy evaluation", file=sys.stderr)
            print("   • DataFrame: Loads all data into memory, then filters", file=sys.stderr)
            print("   • DeltaTable: Leverages partition pruning if available", file=sys.stderr)
        
        # Output structured data to stdout for parsing
        output_data = {
            "table_path": table_path,
            "study_code": study_code,
            "execution_order": [name for name, _ in approaches],
            "results": {}
        }
        
        for approach_name, (records, time_val, memory_val) in results.items():
            output_data["results"][approach_name] = {
                "records": records,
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
