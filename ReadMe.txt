README — Walmart Data Warehouse Project

Overview
This project implements a near-real-time Data Warehouse for Walmart using:
- A Star Schema in MySQL
- A Hybrid Join algorithm implemented in Python
- A two-threaded ETL pipeline
- A full set of OLAP queries for analysis

1. Install Required Software
- Python 3.10+
- pip install mysql-connector-python pandas python-dateutil
- MySQL Server + Workbench

2. Create the Data Warehouse
- Open Create-DW.sql in MySQL Workbench
- Execute script to create all DW tables

3. Place CSV Files in Folder
Ensure the following files are in the same directory as Hybrid-Join.py:
- customer_master_data.csv
- product_master_data.csv
- transactional_data.csv

4. Run HybridJoin ETL
Run:
    python hybrid_join.py

Enter MySQL credentials when prompted.


5. Verify Load
Run the following in MySQL:
SELECT COUNT(*) FROM fact_sales;
SELECT COUNT(*) FROM dim_customer;


6. Running OLAP Queries
Open Queries-DW.sql and run individual queries in MySQL Workbench.


7. Resetting the Data Warehouse
Just run the Create-DW file again.

8. Key Features
- Near real time ETL
- HybridJoin algorithm
- Partition based disk join
- Star schema for Walmart
- Full OLAP analysis
