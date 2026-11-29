# Architecture

The runner is one Python package, `src/reliability_runner/`. The same run manager executes runs for the HTTP server and for the CLI in local mode; only the front differs. The diagrams below are Mermaid, which GitHub renders; each lists the files it reflects.

## Components

```mermaid
flowchart LR
    subgraph front["Front"]
        cli["CLI<br/>cli.py"]
        api["HTTP API<br/>app.py"]
    end
    subgraph core["Run execution"]
        manager["RunManager<br/>queue, admission, trials<br/>runner.py"]
        targets["Targets<br/>HTTP and command<br/>targets.py"]
        checkers["Checkers<br/>equals, regex, json_schema, http<br/>checkers.py"]
        pool["Evaluation pool<br/>worker processes<br/>evalpool.py"]
        guard["Outbound guard and client<br/>netguard.py"]
    end
    subgraph scoring["Scoring and reports"]
        models["Models, Wilson bound<br/>models.py"]
        metrics["pass@k, pass^k<br/>metrics.py"]
        gate["Gate<br/>gate.py"]
        junit["JUnit<br/>junit.py"]
        matrix["Imported matrix<br/>matrix.py"]
    end
    config["Settings from RUNNER_*<br/>config.py"]
    store[("SQLite<br/>store.py")]

    cli -- "run --server" --> api
    cli -- "local mode" --> manager
    cli -- "score" --> matrix
    api --> manager
    api -- "POST /score" --> matrix
    manager --> targets
    manager --> checkers
    manager --> store
    manager --> metrics
    targets --> guard
    checkers --> guard
    targets --> pool
    checkers --> pool
    matrix --> metrics
    metrics --> gate
    metrics --> models
    gate --> models
    manager --> junit
    cli -. "score report" .-> junit
    config -.-> api
    config -.-> manager
    config -.-> guard
```

Reflects: `src/reliability_runner/cli.py`, `app.py`, `runner.py`, `targets.py`, `checkers.py`, `evalpool.py`, `netguard.py`, `models.py`, `metrics.py`, `gate.py`, `junit.py`, `matrix.py`, `config.py`, `store.py`. JSONPath lookups (`jsonpath.py`) run inside the evaluation workers. The stub agent (`stub_agent.py`) is a separate FastAPI app for the quick start and the tests.

## Request flow

From `POST /runs` to the final view the CLI accepts. In local mode the CLI calls the same `validate_for_submit` and `RunManager.submit` in its own process instead of going through HTTP.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client or CLI
    participant A as app.py
    participant M as RunManager (runner.py)
    participant P as Evaluation pool (evalpool.py)
    participant S as Store (store.py)
    participant T as Target and checker

    C->>A: POST /runs with the spec
    A->>A: Host, token, size checks before the body is read
    A->>A: parse RunSpec (models.py), 422 on error
    A->>M: reserve() a queue place
    M-->>A: Reservation, or 429 when the queue is full
    A->>M: validate_for_submit while the connection is watched
    M->>P: compile patterns and schemas, check JSONPath
    P-->>M: ok, or a refusal (422)
    Note over A: a client that disconnected gets no run (499)
    A->>M: submit(spec, reservation)
    M->>S: create_run
    M-->>A: run id, queued
    A-->>C: 202 {"id", "status"}
    loop every trial, interleaved by case
        alt http target
            M->>T: request through the outbound guard (targets.py, netguard.py)
        else command target
            M->>T: run the allowlisted program, clean environment (targets.py)
        end
        T-->>M: answer, or a failure
        M->>P: answer_path lookup (JSONPath), when the target sets one
        alt equals checker
            M->>M: compare in process (checkers.py)
        else regex or json_schema checker
            M->>P: match or validate in a worker
        else http checker
            M->>T: checker request (forwarding rules apply)
        end
        M->>S: record outcome and redacted detail
    end
    M->>S: final status and gate verdict
    loop until an answer with the run's id shows a final view that passes the final check, or --wait-timeout passes
        C->>A: GET /runs/{id}
        A->>M: view: live score (metrics.py, gate.py)
        A-->>C: run view
    end
    C->>C: recompute the score from the counts and check the view (cli.py)
    C->>C: exit 0, 1 (gate failed) or 2
```

Reflects: `src/reliability_runner/app.py` (`create_app`, `_unless_disconnected`), `runner.py` (`RunManager.reserve`, `submit`, `_execute`, `stored_detail`, `validate_for_submit`), `targets.py`, `checkers.py`, `evalpool.py`, `store.py`, `metrics.py`, `gate.py`, `cli.py` (`_wait_for_run`, `_check_terminal_view`).

## Run state machine

```mermaid
stateDiagram-v2
    [*] --> queued: submit
    queued --> running: dispatched (at most RUNNER_MAX_ACTIVE_RUNS)
    queued --> cancelled: cancel
    running --> cancelling: cancel
    running --> completed: all trials done, at least one answer
    running --> failed: no trial produced an answer
    running --> failed: run exceeded RUNNER_MAX_RUN_SECONDS
    running --> failed: internal error
    cancelling --> cancelled: workers stopped
    queued --> failed: interrupted by a server restart
    running --> failed: interrupted by a server restart
    cancelling --> failed: interrupted by a server restart
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
```

The statuses are `RunStatus` in `src/reliability_runner/models.py`; `completed`, `failed` and `cancelled` are terminal (`TERMINAL_STATUSES`). The transitions are in `src/reliability_runner/runner.py` (`RunManager.cancel`, `_dispatch`, `_execute`, `_finish`) and `store.py` (`Store.open` fails the runs a previous process left `queued`, `running` or `cancelling`). A cancel accepted with 202 wins over a final status computed at the same time: `_finish` turns it into `cancelled`. Only a `completed` run has a gate verdict. A cancel of a terminal run answers 409.

## Trust boundaries

```mermaid
flowchart TB
    subgraph clients["Untrusted: API clients and run specs"]
        client["HTTP client or CLI"]
    end
    subgraph runner["Runner process (trusted)"]
        inbound["Inbound checks<br/>Host, bearer token, body size<br/>app.py"]
        spec["Spec checks<br/>queue admission, limits, nesting<br/>models.py, runner.py"]
        secrets["Secrets: RUNNER_SECRET_* from the environment<br/>bound to origins by _HOSTS<br/>config.py"]
        redact["Redaction of every stored detail,<br/>again on the read path (view, trials, JUnit)<br/>config.py, runner.py, junit.py"]
        outbound["Outbound guard<br/>schemes, address policy at connect time,<br/>no redirects, cookies or compression<br/>netguard.py"]
        db[("SQLite: specs as submitted<br/>(secrets by reference only; literal inputs<br/>and plain headers as written),<br/>redacted details<br/>store.py")]
    end
    subgraph workers["Evaluation workers (separate processes, time limit)"]
        eval["regex, JSON Schema, JSONPath<br/>evalpool.py"]
    end
    subgraph external["Untrusted: what the runner calls"]
        target["HTTP targets"]
        judge["HTTP checkers"]
        program["Command targets<br/>local programs, no sandbox<br/>targets.py"]
    end

    client -- "token checked before the body is read" --> inbound
    inbound --> spec
    spec -- "patterns and schemas" --> eval
    spec --> db
    secrets -- "only to listed origins" --> outbound
    outbound -- "every request: address policy at connect time;<br/>with a secret: https, or http only to an origin listed with its port" --> target
    outbound -- "output forwarded only to origins allowed for every secret the target used" --> judge
    secrets -- "env_from only, clean environment" --> program
    target -- "answers, size-limited" --> outbound
    outbound --> redact
    program --> redact
    redact --> db
    db -. "details and run errors on read" .-> redact
    redact -. "redacted again with the current values" .-> client
```

Reflects: `src/reliability_runner/app.py` (`AuthMiddleware`, Host and size checks), `config.py` (`Settings`, `redact`, `canonical_host`, `parse_origin`), `netguard.py` (`parse_endpoint`, `origin_refusal`, `check_forwarding`, `make_client`), `runner.py` (`stored_detail`, and on the read path `RunManager.view`, `trials` and `junit`, with `written_detail` for the JUnit report), `junit.py` (`to_junit_xml`), `targets.py` (command targets), `evalpool.py`, `store.py`.

The boundaries in words:

- Inbound: every request passes the Host check, the token check and the size check before its body is read. Run specs are untrusted data; they name secrets but never hold their values.
- Secrets: values live only in the server's environment. A value goes to an origin only when its `_HOSTS` list names it, and the output of a target that used secrets goes to an HTTP checker only on an origin allowed for all of them. Every stored detail is redacted, and details and run errors are redacted again with the current values when they leave the service.
- Outbound: targets and checkers are untrusted. The guard checks every resolved address at connect time and refuses redirects, cookies and compressed answers.
- Evaluation: hostile patterns and schemas run in separate processes with a hard time limit, so they cannot stall the server.
- Command targets run as the server user without a sandbox; they are off by default and meant for trusted specs only (see [Limits](limits.md#command-targets)).
