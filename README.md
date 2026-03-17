# 🏗️ Near Real-Time Data Warehouse with Hybrid Join

This project implements a near real-time data warehouse system that processes streaming transactional data and integrates it with large-scale master datasets using a custom Hybrid Join algorithm.

The system simulates how large retail platforms handle continuous data ingestion, transformation, and analytical processing for decision-making.

---

## 📌 Overview

Modern retail systems generate massive volumes of transactional data. Traditional batch ETL pipelines are often insufficient for handling continuous data streams efficiently.

This project addresses that challenge by:
- Building a **stream-based ETL pipeline**
- Designing a **star schema data warehouse**
- Implementing a **Hybrid Join algorithm** for efficient stream-to-disk joins
- Supporting **OLAP analysis** for business insights

---

## 🎯 Objectives

- Design a scalable **star schema** for analytical queries  
- Build a **near real-time ETL pipeline**  
- Simulate continuous **transaction data streaming**  
- Implement a **Hybrid Join algorithm** for stream processing  
- Perform **OLAP operations** (slice, dice, roll-up, drill-down)  

---

## 🗂️ Data Sources

The system uses three main datasets:

- Customer Master Data  
- Product Master Data  
- Transactional Data Stream  

The transactional dataset simulates real-time streaming input.

---

## ⚙️ ETL Pipeline

### 1. Extract
- Streaming transactional data using a producer thread  
- Product data loaded and partitioned from disk  
- Customer data cached in memory  
- Supplier & store extracted dynamically  

### 2. Transform
- Customer and product enrichment  
- Data mapping to dimensions  
- Revenue calculation  
- Real-time transformation using consumer thread  

### 3. Load
- Batch insertion into fact table  
- Continuous streaming ingestion  
- Dimension table updates  

---

## 🔄 Hybrid Join Algorithm

A core component of this project is the **Hybrid Join algorithm**, designed for:

- High-speed data streams  
- Limited memory environments  
- Large disk-based datasets  

### Key Components:
- Stream buffer  
- Hash table (10,000 slots)  
- FIFO queue (doubly linked list)  
- Disk partitions (vP = 500)  
- Disk buffer  
- Two-thread architecture (Producer + Consumer)  

### How It Works:
1. Stream tuples are inserted into a hash table  
2. Keys are tracked in FIFO order  
3. Relevant disk partitions are loaded  
4. Matching records are joined and enriched  
5. Process repeats continuously  

---

## 📊 OLAP Analysis

The data warehouse supports analytical queries such as:

- Sales trends over time  
- Customer demographic analysis  
- Store and supplier performance  
- Product category insights  

A total of 20 OLAP queries were executed to evaluate business performance.

---

## 🛠️ Technologies Used

- Python (ETL & processing)  
- SQL (Data warehouse & queries)  
- Multithreading (Producer-Consumer model)  
- Data Structures:
  - Hash Tables  
  - Queues  
  - Disk Partitioning  

---

## 📁 Project Structure
