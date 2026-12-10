FROM python:3.12-slim
WORKDIR /app
COPY courier-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY schemas ./schemas
COPY courier-service/ .
CMD ["python", "-u", "main.py"]
