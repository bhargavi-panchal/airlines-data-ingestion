# Airline Data Injection Project - AWS ETL Pipeline

## Project Overview

The **Airline Data Injection Project** is an end-to-end ETL pipeline implemented using **AWS services**. This project automates the ingestion, transformation, and loading of airline flight data from **S3** into **Amazon Redshift**, with monitoring and notifications handled via **Step Functions, EventBridge, Glue, SNS, and CloudWatch**.

This pipeline is designed for scalable and automated processing of CSV data files, supporting conditional transformations and error handling.

---

## Architecture

![Architecture-Diagram.png](https://github.com/bhargavi-panchal/airlines-data-ingestion/blob/main/Architecture-Diagram.png)

### Key Components:

1. **S3 (Landing Zone)** – Source bucket where CSV files are uploaded.

2. **EventBridge Rule** – Triggers the Step Function on new `.csv` file uploads.

3. **Step Functions** – Orchestrates the workflow:
   - **Get Crawler State** → Wait → Loop until crawler is ready
   - **Start Glue Job** → Conditional checks for success/failure
   - **Choice State** → Sends notifications via SNS

4. **Glue Crawler** – Crawls S3 to create/update metadata for Glue tables.

5. **Glue Job** – Reads data from S3, transforms it, and loads it into Redshift.

6. **CloudWatch Logs** – Monitors execution logs for Glue jobs and Step Functions.

7. **SNS Notifications** – Sends success/failure notifications.

---

## Workflow

1. CSV files are uploaded to the S3 landing zone.
2. EventBridge detects the `.csv` file creation and triggers the Step Function.
3. Step Function orchestrates:
   - Checking Glue Crawler state until ready.
   - Starting Glue Job for data transformation and load into Redshift.
   - Sending SNS notifications based on Glue Job success or failure.
4. CloudWatch logs monitor the execution at every step for troubleshooting.

---

## Error Handling

- If the Glue Job fails at any step:
  - SNS notification is triggered to alert stakeholders.
  - Step Functions handle retries or alternate flows.

---

## Prerequisites

- AWS S3 Bucket
- AWS Glue (Crawler & Job)
- Amazon Redshift Cluster
- CloudWatch Monitoring
- SNS Topic
- Step Functions State Machine
- EventBridge Rule

---

## Deployment Instructions

1. Create an S3 bucket for landing CSV files.
2. Configure the Glue Crawler to point to the S3 bucket.
3. Create a Glue Job for data transformation and Redshift load.
4. Set up CloudWatch logging for Glue and Step Functions.
5. Define Step Functions to orchestrate Crawler & Glue Job execution.
6. Create an EventBridge rule to trigger Step Function on S3 file upload.
7. Configure SNS topics for success and failure notifications.
8. Test end-to-end execution by uploading sample CSV files.

---

## Credits
- This project is based on a tutorial by [Shashank Mishra]([Link to the tutorial](https://www.youtube.com/watch?v=35Du026h-KY)).

---

