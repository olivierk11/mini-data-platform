# Test runner image: runs inside the Docker network so it can reach every service by name
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
CMD ["pytest", "-v", "tests"]
