FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir fastapi>=0.115.0 uvicorn[standard]>=0.32.0 pydantic>=2.9.0

COPY server.py .

EXPOSE 8001

CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8001"]
