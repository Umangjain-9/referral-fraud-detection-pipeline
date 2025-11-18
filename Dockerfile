#  official Python image
FROM python:3.9-slim

# Install Java 21 AND procps 
RUN apt-get update && \
    apt-get install -y openjdk-21-jre-headless procps && \
    apt-get clean

# working directory
WORKDIR /app

# Copy requirements file
COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir --timeout=600 -r requirements.txt

# Copy the data first
COPY ./data /app/data

# Run the debug command to prove the files are there
RUN ls -l /app/data

# Copy the app code
COPY ./app /app

# Create the output directory inside the container
RUN mkdir -p /app/output

# Command to run the application
CMD ["python", "main.py"]