# 🎯 What This Project Demonstrates

## This isn’t just “cleaning data”—it shows:

- Real ETL design (Extract → Transform → Load)
- Data validation framework
- Handling messy real-world data
- PySpark best practices
- Pipeline thinking

# PySpark ETL Data Cleaning Project

## 📌 Overview
This project demonstrates a complete ETL (Extract, Transform, Load) pipeline using PySpark to clean and validate messy employee data.

---

## 🧩 Problem
Raw data contains:
- Null values
- Duplicates
- Invalid formats (dates, salary)
- Inconsistent strings
- Corrupt arrays

---

## ⚙️ Tech Stack
- Python
- PySpark

---

## 🔄 ETL Pipeline

### 1. Extract
- Load raw JSON data into Spark DataFrame

### 2. Transform
- Remove duplicates
- Clean null & empty values
- Normalize strings
- Validate salary, age, gender
- Standardize date formats
- Clean array columns

### 3. Validation
- Check for invalid/null records
- Generate data quality metrics

### 4. Load
- Store cleaned data in Parquet format

---

## 📊 Data Quality Checks
- Invalid names
- Null salary
- Incorrect age
- Invalid dates
- Incorrect gender values

---

## 🚀 How to Run

```bash
pip install -r requirements.txt
python main.py