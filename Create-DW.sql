/*
 Name       : Mahd Kazmi
 Roll No    : 23i-2587
 Section    : DS-(C)
 Course     : Data Warehousing & Business Intelligence 
*/
DROP DATABASE IF EXISTS WalmartDW;
CREATE DATABASE WalmartDW;
USE WalmartDW;


CREATE TABLE Dim_Customer (
    Customer_ID BIGINT PRIMARY KEY,
    Gender VARCHAR(6),
    Age_Group VARCHAR(20),                 
    Occupation_ID INT,                     
    City_Category VARCHAR(5),              
    Stay_In_Current_City_Years INT,        
    Marital_Status TINYINT                 
);


CREATE TABLE Dim_Supplier (
    Supplier_ID INT PRIMARY KEY,
    Supplier_Name VARCHAR(255)
);

CREATE TABLE Dim_Store (
    Store_ID INT PRIMARY KEY,
    Store_Name VARCHAR(255)
);


CREATE TABLE Dim_Product (
    Product_ID VARCHAR(50) PRIMARY KEY,    
    Product_Category VARCHAR(100),
    Price DECIMAL(10,2),
    Store_ID INT,                          
    Supplier_ID INT,                       
    FOREIGN KEY (Store_ID) REFERENCES Dim_Store(Store_ID),
    FOREIGN KEY (Supplier_ID) REFERENCES Dim_Supplier(Supplier_ID)
);


CREATE TABLE Dim_Date (
    Date_ID INT PRIMARY KEY AUTO_INCREMENT,
    Full_Date DATE UNIQUE,
    Day INT,
    Month INT,
    Month_Name VARCHAR(20),
    Quarter INT,
    Year INT,
    Weekday_Weekend VARCHAR(10)            
);

CREATE TABLE Fact_Sales (
    Sale_ID BIGINT PRIMARY KEY AUTO_INCREMENT,
    OrderID BIGINT,                         
    Customer_ID BIGINT,
    Product_ID VARCHAR(50),
    Store_ID INT,
    Supplier_ID INT,
    Date_ID INT,
    Quantity INT,
    Revenue DECIMAL(12,2),
    FOREIGN KEY (Customer_ID) REFERENCES Dim_Customer(Customer_ID),
    FOREIGN KEY (Product_ID) REFERENCES Dim_Product(Product_ID),
    FOREIGN KEY (Store_ID) REFERENCES Dim_Store(Store_ID),
    FOREIGN KEY (Supplier_ID) REFERENCES Dim_Supplier(Supplier_ID),
    FOREIGN KEY (Date_ID) REFERENCES Dim_Date(Date_ID)
);

SHOW TABLES;


