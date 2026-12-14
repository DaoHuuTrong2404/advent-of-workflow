# Challenge 07: Sleigh Bay Rollback

Saga pattern combining sequential task chaining, SDK `RetryPolicy` on every reservation activity, and reverse-order compensation activities upon retry exhaustion.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-07 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
