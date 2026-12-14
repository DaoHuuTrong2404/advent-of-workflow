# Challenge 05: The District Relay

Parent workflow orchestrating per-district child workflows (`call_child_workflow`), each running a 3-activity chain (`load-roster` -> `allocate-capacity` -> `seal-manifest`).

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-05 --dapr-grpc-port 50001 -- python app.py
```

## Run unit tests

```bash
python -m pytest tests -v
```
