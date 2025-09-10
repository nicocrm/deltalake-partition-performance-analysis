# Delta Lake Performance Analysis

Supporting script for the [dev
post](https://dev.to/nicocrm/reading-partitioned-delta-table-with-polars-28bb).
This directory contains comprehensive scripts for Delta Lake performance analysis with two different approaches:

## Scripts Overview

### **Filtering-Based Analysis** (Original)
- `deltalake_performance_comparison.py` - Single run comparison with filtering
- `deltalake_performance_analyzer.py` - Multiple runs with statistical analysis

### **Aggregation-Based Analysis** (New)
- `deltalake_aggregation_comparison.py` - Single run comparison with groupby aggregation
- `deltalake_aggregation_analyzer.py` - Multiple runs with statistical analysis

## Key Differences

### **Filtering Approach** (`deltalake_performance_comparison.py`)
- **Operation**: Filters records where `study_code = 67953964MDD3005`
- **Use Case**: Simple filtering performance comparison
- **Approaches**:
  1. LazyFrame with filter
  2. DataFrame with filter  
  3. DeltaTable with PyArrow partition options

### **Aggregation Approach** (`deltalake_aggregation_comparison.py`)
- **Operation**: Groups by `_lot` column, counts records, then sums counts in Python
- **Use Case**: Showcases streaming vs. in-memory processing capabilities
- **Approaches**:
  1. LazyFrame with groupby aggregation
  2. DataFrame with groupby aggregation  
  3. DeltaTable with PyArrow aggregation

## Usage Examples

### **Single Run Comparisons**

**Filtering:**
```bash
python deltalake_performance_comparison.py /path/to/deltalake/table
```

**Aggregation:**
```bash
python deltalake_aggregation_comparison.py /path/to/deltalake/table
```

### **Multiple Runs with Statistical Analysis**

**Filtering:**
```bash
python deltalake_performance_analyzer.py /path/to/deltalake/table --runs 5
```

**Aggregation:**
```bash
python deltalake_aggregation_analyzer.py /path/to/deltalake/table --runs 5
```

## Features

### **Common Features (All Scripts)**
- **Random execution order** of approaches for unbiased results
- **Structured JSON output** for easy parsing
- **Separated logging** (progress to stderr, results to stdout)
- **Command-line interface** with help text
- **Process isolation** in analyzer scripts

### **Statistical Analysis**
- **Mean and standard deviation** for time and memory usage
- **Coefficient of variation** for consistency analysis
- **Performance comparisons** (speedup ratios, memory efficiency)
- **Best performer identification** based on averages
- **JSON export** for programmatic analysis

### **Aggregation-Specific Insights**
- **Streaming vs. in-memory comparison** between LazyFrame and DataFrame
- **Memory efficiency analysis** for large dataset processing
- **GroupBy performance** showcasing different execution strategies

## Example Output (Aggregation)

```
📈 AGGREGATION STATISTICAL ANALYSIS
================================================================================

Approach                            Time (s)             Memory (MB)           Records        
----------------------------------------------------------------------------------------------
1. LazyFrame + GroupBy              15.234±1.123        125.4±8.2             2500000±0      
2. DataFrame + GroupBy              22.891±2.456         456.7±15.3             2500000±0      
3. DeltaTable + GroupBy             18.567±1.789        198.3±12.1             2500000±0      

🏆 BEST PERFORMERS (Based on Averages):
--------------------------------------------------
⚡ Fastest: 1. LazyFrame + GroupBy
   Average time: 15.234s ± 1.123s
💾 Most Memory Efficient: 1. LazyFrame + GroupBy
   Average memory: 125.4MB ± 8.2MB

🔄 AGGREGATION-SPECIFIC INSIGHTS:
-----------------------------------
• LazyFrame streaming is 1.50x faster than DataFrame in-memory
• LazyFrame uses 3.64x less memory than DataFrame
```

## When to Use Each Approach

### **Use Filtering Scripts When:**
- You want to compare simple filtering performance
- Testing partition pruning capabilities
- Evaluating basic read performance

### **Use Aggregation Scripts When:**
- You want to showcase streaming capabilities
- Testing groupby/aggregation performance
- Comparing memory usage for large datasets
- Evaluating lazy evaluation benefits

## Requirements

- Python 3.7+
- polars
- pandas
- deltalake
- pyarrow
- psutil

## Installation

```bash
pip install polars pandas deltalake pyarrow psutil
```
