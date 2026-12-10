FROM python:3.12-slim
WORKDIR /app
COPY restaurant-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY schemas ./schemas
COPY restaurant-service/ .
CMD ["python", "-u", "main.py"]
