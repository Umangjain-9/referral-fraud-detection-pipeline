# Springer Capital - Referral Fraud Detection Pipeline

## 📋 Project Overview
This project is a data engineering pipeline designed to model a user referral program. [cite_start]It processes raw data from multiple sources, cleans and joins the data, and applies specific business logic to identify potentially fraudulent referral rewards [cite: 3, 13-14].

The application is fully containerized using Docker and utilizes **PySpark** for scalable data processing.

## Tech Stack
* **Language:** Python 3.9
* **Framework:** Apache Spark (PySpark 3.5.0)
* **Containerization:** Docker
* **Java Runtime:** OpenJDK 21 (Headless)

## Project Structure
```text
/
├── app/
│   ├── main.py           # Core pipeline logic (ETL + Fraud Detection)
│   └── profiling.py      # Data profiling script
├── data/                 # Source CSV files (7 tables)
├── docs/
│   ├── data_dictionary.xlsx  # Column definitions for business users
│   └── profiling_report.txt  # Output of the data profiling script
├── output/               # Directory where final reports are saved
├── Dockerfile            # Instructions to build the Docker image
├── requirements.txt      # Python dependencies
└── README.md             # Project documentation


Setup & Installation
Prerequisites
Docker Desktop must be installed and running on your machine.

Ensure all 7 source CSV files are present in the data/ directory.

Build the Docker Image
Open your terminal (PowerShell or Command Prompt) in the project root directory and run:docker build -t referral-pipeline .


Usage Instructions
1. Run the Main Pipeline
This command runs the ETL process, detects fraud, and generates the final report.

For Windows (PowerShell): Replace E:\New_Project with your actual project path if different and run docker run --rm -v "E:\New_Project\output":/app/output referral-pipeline

For macOS/Linux:docker run --rm -v "$(pwd)/output":/app/output referral-pipeline
Output: The final report will be generated in the output/referral_fraud_report/ directory as a CSV file.

2. Run Data Profiling
To view the null counts, distinct value counts, and schema for all tables, run:docker run --rm referral-pipeline python profiling.py
The results will be printed directly to your terminal console.

Output Report
The final report contains 46 rows of data, including details on the referrer, referee, transaction timing, and the final fraud validation flag (is_business_logic_valid).