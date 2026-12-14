# Technical Specification — opensharing-rs

## CLI Contract (`opensharing`)
- `opensharing serve --config examples/shares.toml --bind 127.0.0.1:8088`
- `opensharing ls --profile examples/sample.share [share[.schema]]`
- `opensharing inspect --profile examples/sample.share <share>.<schema>.<asset> --kind <table|volume|model|skill>`
- `opensharing pull --profile examples/sample.share <share>.<schema>.<asset> --out ./downloaded/`
- `opensharing mount --profile examples/sample.share <share>.<schema>.<skill> --target ./.claude/skills/ --lock opensharing.lock [--update-lock]`
- `opensharing verify --lock opensharing.lock`
- `opensharing capture --profile examples/sample.share --out tests/conformance/databricks_live/capture.json [--share <share>] [--schema <schema>]`
- `opensharing eval-fetch --profile examples/sample.share <share>.<schema>.<dataset> --audit-log eval_audit.jsonl`
