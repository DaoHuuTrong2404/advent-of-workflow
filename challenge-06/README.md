# Challenge 06: Vacuum Tube Failure

Parallel fan-out with SDK `RetryPolicy`, Dapr state store (`statestore`) attempt tracking, and unretried non-retryable failure handling for `order-replacement`.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-06 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
