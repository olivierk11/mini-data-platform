FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY generate_sales.py .
ENTRYPOINT ["python", "generate_sales.py"]
