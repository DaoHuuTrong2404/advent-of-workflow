# Challenge 04: Reindeer Telemetry Array

Monitor workflow using durable timers and `continue_as_new` in Dapr Workflow Python.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-04 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
