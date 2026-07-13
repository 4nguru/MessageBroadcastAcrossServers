FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code files
COPY Datamodel.py .
COPY Coordinator.py .
COPY Client.py .

# Expose ports (FastAPI default & custom client ports)
EXPOSE 8000 8001 8002

# Default command (will be overridden for clients)
CMD ["python", "Coordinator.py"]