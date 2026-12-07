# one image for every replica: the http app and the grpc server run in one process
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
COPY protos/ protos/
# generation command: makes booking_pb2.py (messages) and booking_pb2_grpc.py (stub + servicer)
RUN python -m grpc_tools.protoc -I protos --python_out=. --grpc_python_out=. protos/booking.proto
# 8000 = http (and /metrics), 50051 = grpc
EXPOSE 8000 50051
# --no-access-log: main.py writes its own json line per request instead
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
