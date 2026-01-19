from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create Spark Session
spark = SparkSession.builder \
    .appName("Bike Sharing Analysis") \
    .getOrCreate()

# 1. Data Loading & Exploration
print("=" * 50)
print("1. DATA LOADING & EXPLORATION")
print("=" * 50)

# Load the CSV file
df = spark.read.csv("bike_sharing.csv", header=True, inferSchema=True)

# 1.2 Display the schema
print("\n1.2 Schema:")
df.printSchema()

# 1.3 Show the first 5 rows
print("\n1.3 First 5 rows:")
df.show(5)

# 1.4 Count total rentals
total_rentals = df.count()
print(f"\n1.4 Total rentals in dataset: {total_rentals}")

# 2. Create a Temporary View
print("\n" + "=" * 50)
print("2. CREATE TEMPORARY VIEW")
print("=" * 50)
df.createOrReplaceTempView("bike_rentals_view")
print("Temporary view 'bike_rentals_view' created successfully!")

# 3. Basic SQL Queries
print("\n" + "=" * 50)
print("3. BASIC SQL QUERIES")
print("=" * 50)

# 3.1 List all rentals longer than 30 minutes
print("\n3.1 Rentals longer than 30 minutes:")
spark.sql("""
    SELECT rental_id, user_id, duration_minutes, price
    FROM bike_rentals_view
    WHERE duration_minutes > 30
    ORDER BY duration_minutes DESC
""").show()

# 3.2 Show all rentals starting at "Station A"
print("\n3.2 Rentals starting at Station A:")
spark.sql("""
    SELECT rental_id, user_id, start_time, end_time, duration_minutes, price
    FROM bike_rentals_view
    WHERE start_station = 'Station A'
    ORDER BY start_time
""").show()

# 3.3 Calculate total revenue
print("\n3.3 Total revenue:")
total_revenue = spark.sql("SELECT SUM(price) as total_revenue FROM bike_rentals_view")
total_revenue.show()

# 4. Aggregation Queries
print("\n" + "=" * 50)
print("4. AGGREGATION QUERIES")
print("=" * 50)

# 4.1 Count rentals from each start station
print("\n4.1 Rentals per start station:")
spark.sql("""
    SELECT start_station, COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY start_station
    ORDER BY rental_count DESC
""").show()

# 4.2 Average rental duration per start station
print("\n4.2 Average rental duration per start station:")
spark.sql("""
    SELECT start_station, 
           AVG(duration_minutes) as avg_duration,
           COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY start_station
    ORDER BY avg_duration DESC
""").show()

# 4.3 Station with highest number of rentals
print("\n4.3 Station with highest number of rentals:")
spark.sql("""
    SELECT start_station, COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY start_station
    ORDER BY rental_count DESC
    LIMIT 1
""").show()

# 5. Time-Based Analysis
print("\n" + "=" * 50)
print("5. TIME-BASED ANALYSIS")
print("=" * 50)

# 5.1 Extract hour from start_time
print("\n5.1 Extract hour from start_time:")
spark.sql("""
    SELECT rental_id, start_time, 
           HOUR(start_time) as start_hour
    FROM bike_rentals_view
    ORDER BY start_time
""").show(10)

# 5.2 Count bikes rented per hour
print("\n5.2 Bikes rented per hour (peak hours):")
spark.sql("""
    SELECT HOUR(start_time) as hour_of_day,
           COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY HOUR(start_time)
    ORDER BY rental_count DESC
""").show()

# 5.3 Most popular start station during morning (7-12)
print("\n5.3 Most popular start station during morning (7-12):")
spark.sql("""
    SELECT start_station,
           COUNT(*) as morning_rental_count
    FROM bike_rentals_view
    WHERE HOUR(start_time) BETWEEN 7 AND 12
    GROUP BY start_station
    ORDER BY morning_rental_count DESC
""").show()

# 6. User Behavior Analysis
print("\n" + "=" * 50)
print("6. USER BEHAVIOR ANALYSIS")
print("=" * 50)

# 6.1 Average age of users
print("\n6.1 Average age of users:")
spark.sql("SELECT AVG(age) as average_age FROM bike_rentals_view").show()

# 6.2 Count users by gender
print("\n6.2 Users by gender:")
spark.sql("""
    SELECT gender, COUNT(DISTINCT user_id) as user_count
    FROM bike_rentals_view
    GROUP BY gender
    ORDER BY user_count DESC
""").show()

# 6.3 Find which age group rents bicycles the most
print("\n6.3 Rentals by age group:")
spark.sql("""
    SELECT 
        CASE 
            WHEN age BETWEEN 18 AND 30 THEN '18-30'
            WHEN age BETWEEN 31 AND 40 THEN '31-40'
            WHEN age BETWEEN 41 AND 50 THEN '41-50'
            WHEN age >= 51 THEN '51+'
        END as age_group,
        COUNT(*) as rental_count,
        COUNT(DISTINCT user_id) as unique_users
    FROM bike_rentals_view
    GROUP BY 
        CASE 
            WHEN age BETWEEN 18 AND 30 THEN '18-30'
            WHEN age BETWEEN 31 AND 40 THEN '31-40'
            WHEN age BETWEEN 41 AND 50 THEN '41-50'
            WHEN age >= 51 THEN '51+'
        END
    ORDER BY rental_count DESC
""").show()

# Additional insights
print("\n" + "=" * 50)
print("ADDITIONAL INSIGHTS")
print("=" * 50)

# Peak usage by hour and station
print("\nPeak usage by hour and station:")
spark.sql("""
    SELECT HOUR(start_time) as hour,
           start_station,
           COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY HOUR(start_time), start_station
    ORDER BY rental_count DESC
    LIMIT 10
""").show()

# Average price by duration
print("\nAverage price by duration categories:")
spark.sql("""
    SELECT 
        CASE 
            WHEN duration_minutes <= 20 THEN 'Short (≤20 min)'
            WHEN duration_minutes <= 30 THEN 'Medium (21-30 min)'
            ELSE 'Long (>30 min)'
        END as duration_category,
        AVG(price) as avg_price,
        COUNT(*) as rental_count
    FROM bike_rentals_view
    GROUP BY 
        CASE 
            WHEN duration_minutes <= 20 THEN 'Short (≤20 min)'
            WHEN duration_minutes <= 30 THEN 'Medium (21-30 min)'
            ELSE 'Long (>30 min)'
        END
    ORDER BY avg_price DESC
""").show()

# Close Spark session
spark.stop()
print("\nAnalysis completed successfully!")
