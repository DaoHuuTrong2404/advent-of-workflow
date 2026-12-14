# Challenge 02: Assembly Bay Seven

Fan-out / fan-in parallel `manufacture` workflow using Dapr Workflow (`when_all`) in Python.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-02 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
