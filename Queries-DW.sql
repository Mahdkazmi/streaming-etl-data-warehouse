/*
Name: Muhammad Mahd kazmi
Roll Number: 23i-2587
Section: DS-(C)
Course: Data Warehousing and Business Intelligence
*/

use walmartdw;

-- since frequently used i am making them parameters can change according to requirements 
SET @year = 2020;          
SET @months_back = 6;      

-- 1) top 5 revenue-generating products weekday/weekend with monthly drill-down
SELECT 
    p.Product_ID,
    p.Product_Category,
    d.Month,
    d.Month_Name,
    d.Weekday_Weekend,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year                                            -- year = 2020 paramter already set above 
GROUP BY p.Product_ID, p.Product_Category, d.Month, d.Month_Name, d.Weekday_Weekend
ORDER BY Total_Revenue DESC
LIMIT 5;

-- 2) customer demographics by purchase amount with city category breakdown
SELECT 
    c.Gender,
    c.Age_Group,
    c.City_Category,
    SUM(f.Revenue) AS Total_Purchase
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
GROUP BY c.Gender, c.Age_Group, c.City_Category
ORDER BY Total_Purchase DESC;

-- 3) product category sales by occupation
SELECT
    c.Occupation_ID,
    p.Product_Category,
    SUM(f.Revenue) AS Total_Sales
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
GROUP BY c.Occupation_ID, p.Product_Category;

-- 4) purchases by gender and age Group with quarterly trend
SELECT 
    c.Gender,
    c.Age_Group,
    d.Quarter,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY c.Gender, c.Age_Group, d.Quarter
ORDER BY d.Quarter;

-- 5) top (5) occupations by product category sales
SELECT
    p.Product_Category,
    c.Occupation_ID,
    SUM(f.Revenue) AS Total_Sales
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
GROUP BY p.Product_Category, c.Occupation_ID
ORDER BY Total_Sales DESC
LIMIT 5;

-- 6) city category performance by marital Status (last 6 months)
SELECT 
    c.City_Category,
    c.Marital_Status,
    d.Month,
    d.Month_Name,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
  AND d.Month BETWEEN 7 AND 12     -- for the last 6 months (july - december)
GROUP BY 
    c.City_Category,
    c.Marital_Status,
    d.Month,
    d.Month_Name
ORDER BY d.Month;

-- 7) average purchase amount by stay duration and gender
SELECT
    c.Stay_In_Current_City_Years,
    c.Gender,
    AVG(f.Revenue) AS Avg_Purchase
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
GROUP BY c.Stay_In_Current_City_Years, c.Gender;

-- 8) top (5) revenue generating cities by product category
SELECT
    c.City_Category,
    p.Product_Category,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
GROUP BY c.City_Category, p.Product_Category
ORDER BY Total_Revenue DESC
LIMIT 5;

-- 9) monthly sales growth by product category
SELECT
    p.Product_Category,
    d.Month,
    SUM(f.Revenue) AS Revenue
FROM Fact_Sales f
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY p.Product_Category, d.Month
ORDER BY p.Product_Category, d.Month;

-- 10) weekend vs weekday sales by age group
SELECT
    c.Age_Group,
    d.Weekday_Weekend,
    SUM(f.Revenue) AS Total_Sales
FROM Fact_Sales f
JOIN Dim_Customer c ON f.Customer_ID = c.Customer_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY c.Age_Group, d.Weekday_Weekend;

-- 11) similar to the first one 
SELECT 
    p.Product_ID,
    p.Product_Category,
    d.Month,
    d.Month_Name,
    d.Weekday_Weekend,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY p.Product_ID, p.Product_Category, d.Month, d.Month_Name, d.Weekday_Weekend
ORDER BY Total_Revenue DESC
LIMIT 5;

-- 12) store revenue growth rate quarterly (choosing 2017)
SELECT
    f.Store_ID,
    d.Quarter,
    SUM(f.Revenue) AS Revenue
FROM Fact_Sales f
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = 2017
GROUP BY f.Store_ID, d.Quarter
ORDER BY f.Store_ID, d.Quarter;

-- 13) supplier sales contribution by store and product name (no product name inside the product master data)
SELECT
    s.Store_Name,
    sup.Supplier_Name,
    p.Product_ID,
    SUM(f.Revenue) AS Total_Sales
FROM Fact_Sales f
JOIN Dim_Store s ON f.Store_ID = s.Store_ID
JOIN Dim_Supplier sup ON f.Supplier_ID = sup.Supplier_ID
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
GROUP BY s.Store_Name, sup.Supplier_Name, p.Product_ID
ORDER BY s.Store_Name, sup.Supplier_Name, Total_Sales DESC;

-- 14) seasonal analysis of product sales 
SELECT
    p.Product_ID,
    CASE 
        WHEN d.Month IN (12,1,2) THEN 'Winter'
        WHEN d.Month IN (3,4,5) THEN 'Spring'
        WHEN d.Month IN (6,7,8) THEN 'Summer'
        WHEN d.Month IN (9,10,11) THEN 'Fall'
    END AS Season,
    SUM(f.Revenue) AS Total_Sales
FROM Fact_Sales f
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY p.Product_ID, Season
ORDER BY p.Product_ID, Season;

-- 15) monthly revenue volatility per store and supplier wise
SELECT
    f.Store_ID,
    f.Supplier_ID,
    d.Month,
    SUM(f.Revenue) AS Revenue
FROM Fact_Sales f
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY f.Store_ID, f.Supplier_ID, d.Month
ORDER BY f.Store_ID, f.Supplier_ID, d.Month;

-- 16) top 5 products bought together
SELECT
    a.Product_ID AS Product_A,
    b.Product_ID AS Product_B,
    COUNT(*) AS times_bought_together
FROM Fact_Sales a
JOIN Fact_Sales b 
    ON a.OrderID = b.OrderID 
   AND a.Product_ID < b.Product_ID
GROUP BY a.Product_ID, b.Product_ID
ORDER BY Times_Bought_Together DESC
LIMIT 5;

-- 17) Yearly Revenue Trends with rollup
SELECT
    f.Store_ID,
    f.Supplier_ID,
    f.Product_ID,
    SUM(f.Revenue) AS Total_Revenue
FROM Fact_Sales f
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY f.Store_ID, f.Supplier_ID, f.Product_ID WITH ROLLUP
ORDER BY f.Store_ID, f.Supplier_ID, f.Product_ID;


-- 18) Revenue & Volume for each Product (H1 vs H2)
SELECT
    p.Product_ID,
    SUM(CASE WHEN d.Month BETWEEN 1 AND 6 THEN f.Revenue END) AS H1_Revenue,
    SUM(CASE WHEN d.Month BETWEEN 7 AND 12 THEN f.Revenue END) AS H2_Revenue,
    SUM(f.Revenue) AS Total_Revenue,

    SUM(CASE WHEN d.Month BETWEEN 1 AND 6 THEN f.Quantity END) AS H1_Qty,
    SUM(CASE WHEN d.Month BETWEEN 7 AND 12 THEN f.Quantity END) AS H2_Qty,
    SUM(f.Quantity) AS Total_Qty
FROM Fact_Sales f
JOIN Dim_Product p ON f.Product_ID = p.Product_ID
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
WHERE d.Year = @year
GROUP BY p.Product_ID;

-- 19) identify revenue spikes
WITH daily AS (
    SELECT
        p.Product_ID,
        d.Full_Date,
        SUM(f.Revenue) AS Daily_Revenue
    FROM Fact_Sales f
    JOIN Dim_Product p ON f.Product_ID = p.Product_ID
    JOIN Dim_Date d ON f.Date_ID = d.Date_ID
    WHERE d.Year = @year
    GROUP BY p.Product_ID, d.Full_Date
),
avg_daily AS (
    SELECT Product_ID, AVG(Daily_Revenue) AS Avg_Revenue
    FROM daily
    GROUP BY Product_ID
)
SELECT
    d.Product_ID,
    d.Full_Date,
    d.Daily_Revenue,
    a.Avg_Revenue
FROM daily d
JOIN avg_daily a USING (Product_ID)
WHERE d.Daily_Revenue > 2 * a.Avg_Revenue
ORDER BY d.Daily_Revenue DESC;

-- 20) create View store_quarterly_sales
CREATE OR REPLACE VIEW STORE_QUARTERLY_SALES AS
SELECT
    f.Store_ID,
    d.Year,
    d.Quarter,
    SUM(f.Revenue) AS Quarterly_Revenue
FROM Fact_Sales f
JOIN Dim_Date d ON f.Date_ID = d.Date_ID
GROUP BY f.Store_ID, d.Year, d.Quarter
ORDER BY f.Store_ID, d.Year, d.Quarter;

