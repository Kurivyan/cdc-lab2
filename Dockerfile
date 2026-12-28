FROM python:3.13-slim
WORKDIR /app
COPY node.py .
ENV PYTHONUNBUFFERED=1
STOPSIGNAL SIGINT
CMD ["python", "node.py"]
