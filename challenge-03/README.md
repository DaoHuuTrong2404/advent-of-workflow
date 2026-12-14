# Challenge 03: The Nice List Terminal

External event (`verdict`) raced against a durable timer (`when_any`) using Dapr Workflow in Python.

## Run with Dapr

Runs both Path A (operator verdict `naughty`) and Path B (timer timeout -> default `nice`):

```bash
pip install -r requirements.txt
dapr run --app-id challenge-03 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
