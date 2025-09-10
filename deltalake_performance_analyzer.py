#!/usr/bin/env python3
"""
Delta Lake Performance Analyzer

This script runs the deltalake_performance_comparison.py script multiple times
in separate processes and analyzes the results to provide statistical insights.

Features:
- Runs 3 isolated processes for unbiased results
- Calculates averages, standard deviations, and confidence intervals
- Provides statistical analysis and insights
- Optional visualization of results
"""

import subprocess
import json
import statistics
import sys
import argparse
from typing import Dict, List, Tuple, Any
from pathlib import Path
import time


class PerformanceAnalyzer:
    """Analyze performance results across multiple runs."""
    
    def __init__(self, num_runs: int = 3):
        self.num_runs = num_runs
        self.results = []
        self.table_path = None
        self.study_code = None
    
    def run_single_comparison(self, table_path: str, study_code: str = "67953964MDD3005") -> Dict[str, Any]:
        """Run a single performance comparison."""
        try:
            # Run the comparison script with command-line arguments
            result = subprocess.run(
                [sys.executable, "deltalake_performance_comparison.py", table_path, "--study-code", study_code, "--quiet"],
                capture_output=True,
                text=True,
                timeout=300  # 5 minute timeout
            )
            
            if result.returncode != 0:
                print(f"❌ Error running comparison: {result.stderr}", file=sys.stderr)
                return None
            
            # Parse JSON output
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError as e:
                print(f"❌ Error parsing JSON output: {e}", file=sys.stderr)
                print(f"Raw output: {result.stdout}", file=sys.stderr)
                return None
                
        except subprocess.TimeoutExpired:
            print("⏰ Comparison timed out after 5 minutes", file=sys.stderr)
            return None
        except Exception as e:
            print(f"❌ Unexpected error: {e}", file=sys.stderr)
            return None
    
    def run_multiple_comparisons(self, table_path: str, study_code: str = "67953964MDD3005") -> List[Dict[str, Any]]:
        """Run multiple comparisons and collect results."""
        print(f"🚀 Starting {self.num_runs} performance comparisons...")
        print("=" * 60)
        
        results = []
        
        for i in range(self.num_runs):
            print(f"\n📊 Run {i+1}/{self.num_runs}")
            print("-" * 30)
            
            result = self.run_single_comparison(table_path, study_code)
            if result:
                results.append(result)
                self.table_path = result.get("table_path")
                self.study_code = result.get("study_code")
                print(f"✅ Run {i+1} completed successfully")
            else:
                print(f"❌ Run {i+1} failed")
            
            # Small delay between runs to avoid resource conflicts
            if i < self.num_runs - 1:
                time.sleep(2)
        
        self.results = results
        return results
    
    def calculate_statistics(self) -> Dict[str, Dict[str, float]]:
        """Calculate statistics for each approach across all runs."""
        if not self.results:
            return {}
        
        # Collect data for each approach
        approach_data = {}
        
        for result in self.results:
            for approach_name, metrics in result["results"].items():
                if approach_name not in approach_data:
                    approach_data[approach_name] = {
                        "times": [],
                        "memory": [],
                        "records": []
                    }
                
                approach_data[approach_name]["times"].append(metrics["time_seconds"])
                approach_data[approach_name]["memory"].append(metrics["memory_mb"])
                approach_data[approach_name]["records"].append(metrics["records"])
        
        # Calculate statistics
        stats = {}
        for approach_name, data in approach_data.items():
            times = data["times"]
            memory = data["memory"]
            records = data["records"]
            
            stats[approach_name] = {
                "time_mean": statistics.mean(times),
                "time_std": statistics.stdev(times) if len(times) > 1 else 0,
                "time_min": min(times),
                "time_max": max(times),
                "memory_mean": statistics.mean(memory),
                "memory_std": statistics.stdev(memory) if len(memory) > 1 else 0,
                "memory_min": min(memory),
                "memory_max": max(memory),
                "records_mean": statistics.mean(records),
                "records_std": statistics.stdev(records) if len(records) > 1 else 0,
                "records_min": min(records),
                "records_max": max(records)
            }
        
        return stats
    
    def print_analysis(self, stats: Dict[str, Dict[str, float]]):
        """Print detailed analysis of the results."""
        print("\n" + "="*80)
        print("📈 STATISTICAL ANALYSIS")
        print("="*80)
        
        if not stats:
            print("❌ No data available for analysis")
            return
        
        # Print summary table
        print(f"\n{'Approach':<35} {'Time (s)':<20} {'Memory (MB)':<20} {'Records':<15}")
        print("-" * 90)
        
        for approach, data in stats.items():
            time_str = f"{data['time_mean']:.3f}±{data['time_std']:.3f}"
            memory_str = f"{data['memory_mean']:.1f}±{data['memory_std']:.1f}"
            records_str = f"{data['records_mean']:.0f}±{data['records_std']:.0f}"
            
            print(f"{approach:<35} {time_str:<20} {memory_str:<20} {records_str:<15}")
        
        # Find best performers
        print("\n🏆 BEST PERFORMERS (Based on Averages):")
        print("-" * 50)
        
        fastest_approach = min(stats.keys(), key=lambda x: stats[x]['time_mean'])
        most_efficient_approach = min(stats.keys(), key=lambda x: stats[x]['memory_mean'])
        
        print(f"⚡ Fastest: {fastest_approach}")
        print(f"   Average time: {stats[fastest_approach]['time_mean']:.3f}s ± {stats[fastest_approach]['time_std']:.3f}s")
        
        print(f"💾 Most Memory Efficient: {most_efficient_approach}")
        print(f"   Average memory: {stats[most_efficient_approach]['memory_mean']:.1f}MB ± {stats[most_efficient_approach]['memory_std']:.1f}MB")
        
        # Statistical significance analysis
        print("\n📊 STATISTICAL INSIGHTS:")
        print("-" * 30)
        
        approaches = list(stats.keys())
        if len(approaches) >= 2:
            # Compare fastest vs others
            fastest_time = stats[fastest_approach]['time_mean']
            fastest_std = stats[fastest_approach]['time_std']
            
            for approach in approaches:
                if approach != fastest_approach:
                    other_time = stats[approach]['time_mean']
                    other_std = stats[approach]['time_std']
                    
                    speedup = other_time / fastest_time
                    print(f"• {approach} is {speedup:.2f}x slower than {fastest_approach}")
            
            # Memory comparison
            most_efficient_memory = stats[most_efficient_approach]['memory_mean']
            most_efficient_std = stats[most_efficient_approach]['memory_std']
            
            for approach in approaches:
                if approach != most_efficient_approach:
                    other_memory = stats[approach]['memory_mean']
                    other_std = stats[approach]['memory_std']
                    
                    memory_ratio = other_memory / most_efficient_memory
                    print(f"• {approach} uses {memory_ratio:.2f}x more memory than {most_efficient_approach}")
        
        # Consistency analysis
        print("\n🎯 CONSISTENCY ANALYSIS:")
        print("-" * 25)
        
        for approach, data in stats.items():
            time_cv = (data['time_std'] / data['time_mean']) * 100 if data['time_mean'] > 0 else 0
            memory_cv = (data['memory_std'] / data['memory_mean']) * 100 if data['memory_mean'] > 0 else 0
            
            print(f"• {approach}:")
            print(f"  - Time CV: {time_cv:.1f}% ({'Very consistent' if time_cv < 5 else 'Moderately consistent' if time_cv < 15 else 'Variable'})")
            print(f"  - Memory CV: {memory_cv:.1f}% ({'Very consistent' if memory_cv < 5 else 'Moderately consistent' if memory_cv < 15 else 'Variable'})")
    
    def save_results(self, stats: Dict[str, Dict[str, float]], output_file: str = None):
        """Save results to a JSON file."""
        if not output_file:
            timestamp = time.strftime("%Y%m%d_%H%M%S")
            output_file = f"deltalake_performance_analysis_{timestamp}.json"
        
        output_data = {
            "metadata": {
                "table_path": self.table_path,
                "study_code": self.study_code,
                "num_runs": self.num_runs,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            },
            "raw_results": self.results,
            "statistics": stats
        }
        
        with open(output_file, 'w') as f:
            json.dump(output_data, f, indent=2)
        
        print(f"\n💾 Results saved to: {output_file}")


def main():
    """Main function."""
    parser = argparse.ArgumentParser(description="Analyze Delta Lake performance across multiple runs")
    parser.add_argument("table_path", help="Path to the Delta Lake table")
    parser.add_argument("--study-code", default="67953964MDD3005", help="Study code to filter by (default: 67953964MDD3005)")
    parser.add_argument("--runs", "-r", type=int, default=3, help="Number of runs (default: 3)")
    parser.add_argument("--output", "-o", help="Output file for results (default: auto-generated)")
    parser.add_argument("--quiet", "-q", action="store_true", help="Suppress progress output")
    
    args = parser.parse_args()
    
    if not args.quiet:
        print("🔬 Delta Lake Performance Analyzer")
        print("=" * 40)
        print(f"Table path: {args.table_path}")
        print(f"Study code: {args.study_code}")
        print(f"Number of runs: {args.runs}")
        print()
    
    # Check if comparison script exists
    if not Path("deltalake_performance_comparison.py").exists():
        print("❌ deltalake_performance_comparison.py not found in current directory")
        sys.exit(1)
    
    # Run analysis
    analyzer = PerformanceAnalyzer(num_runs=args.runs)
    results = analyzer.run_multiple_comparisons(args.table_path, args.study_code)
    
    if not results:
        print("❌ No successful runs completed")
        sys.exit(1)
    
    # Calculate and display statistics
    stats = analyzer.calculate_statistics()
    analyzer.print_analysis(stats)
    
    # Save results
    analyzer.save_results(stats, args.output)
    
    print(f"\n✅ Analysis complete! {len(results)}/{args.runs} runs successful")


if __name__ == "__main__":
    main()
