# Spark SQL Bike Sharing Analysis

This repository contains a comprehensive Spark SQL analysis of a bike-sharing system dataset, demonstrating various SQL operations and data analysis techniques.

## Files

- `bike_sharing.csv` - Sample dataset containing bike rental transactions
- `spark_sql_bike_analysis.py` - Complete Spark SQL solution with all exercises
- `requirements.txt` - Python dependencies
- `README.md` - This file

## Setup

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Run the analysis:
```bash
python spark_sql_bike_analysis.py
```

## Dataset Structure

The dataset contains the following columns:
- `rental_id` - Unique ID for each rental
- `user_id` - Unique ID of the user
- `age` - User's age
- `gender` - M or F
- `start_time` - Rental start timestamp
- `end_time` - Rental end timestamp
- `start_station` - Where the bike was picked up
- `end_station` - Where the bike was returned
- `duration_minutes` - Length of the trip
- `price` - Rental cost in dollars

## Analysis Sections

### 1. Data Loading & Exploration
- Load CSV into Spark DataFrame
- Display schema and sample data
- Count total rentals

### 2. Temporary View Creation
- Create SQL view for queries

### 3. Basic SQL Queries
- Find rentals longer than 30 minutes
- Show rentals from Station A
- Calculate total revenue

### 4. Aggregation Queries
- Count rentals per station
- Average duration per station
- Identify most popular station

### 5. Time-Based Analysis
- Extract hour from timestamps
- Find peak hours
- Analyze morning station popularity

### 6. User Behavior Analysis
- Average user age
- Gender distribution
- Age group analysis

## Additional Insights

The script also provides:
- Peak usage by hour and station
- Price analysis by duration categories
- Comprehensive statistical summaries

## Requirements

- Python 3.7+
- Apache Spark (PySpark)
- Java Runtime Environment (JRE)
