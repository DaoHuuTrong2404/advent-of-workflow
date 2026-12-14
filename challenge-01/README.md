# Challenge 01: The Pneumatic Letter Tube

Sequential task chaining (`extract-wishes` -> `check-nice-list` -> `assign-gift`) using Dapr Workflow in Python.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-01 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
