FROM python:3.14-slim
WORKDIR /app
RUN pip install --no-cache-dir "boto3>=1.35,<2" "psutil>=6,<9"
COPY pairs.py pipeline.py ./
COPY data/hh-it-ai.ndjson data/skills-2-reference.csv /app/data/
COPY data/lab2/ /app/data/lab2/
USER 10001:10001
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
ENTRYPOINT ["python", "/app/pairs.py"]
