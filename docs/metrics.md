# Metrics

The estimators are in `src/reliability_runner/metrics.py`; the Wilson interval is `wilson_interval` in `src/reliability_runner/models.py`, re-exported by `metrics.py`, so the run spec check and the score use the same function.

## Per case

For one case, n is the number of counted trials and c the number of passed trials.

- pass@k = 1 - C(n - c, k) / C(n, k), the unbiased estimator of Chen et al. 2021, "Evaluating Large Language Models Trained on Code", arXiv:2107.03374, section 2.1, equation 1. It is 1 when n - c < k.
- pass^k = C(c, k) / C(n, k), from Yao et al. 2024, "tau-bench", arXiv:2406.12045, section 3. It is 0 when c < k.
- pass_rate = c / n. At k = 1 both metrics equal the pass rate.
- ci95: the Wilson score interval on p = c / n with z = 1.959964 (the 0.975 quantile of the standard normal distribution; in the code the literal 1.9599639845400543, its correctly rounded double, so intervals are the same on every platform): center = (p + z^2 / 2n) / (1 + z^2 / n), half width = z / (1 + z^2 / n) * sqrt(p (1 - p) / n + z^2 / 4n^2), clamped to [0, 1].
- When n < k, pass@k and pass^k have no value (null). This matches Google ADK v2.15.0, `src/google/adk/evaluation/_multi_run_aggregation_methods.py` ([source](https://github.com/google/adk-python/blob/v2.15.0/src/google/adk/evaluation/_multi_run_aggregation_methods.py)): n is the decided runs (passed plus failed), and the value is None when fewer than k runs are decided. Inspect AI offers the same two metrics as the `pass_at_{k}` and `pass_k_{k}` epoch reducers (its documentation gives the definitions and cites the same two papers, not the formula it computes) ([metrics](https://inspect.aisi.org.uk/metrics.html)). Both sources checked 28 November 2026.
- The ratios are computed exactly on integers and rounded to float once.

## Error policy

With `fail` (default) every trial counts and errored and timed out trials count as failures. With `exclude` only passed and failed trials count; errored and timed out trials are left out of n and still shown in the counts. Combine `exclude` with `max_excluded_per_case` in the gate (see [Run spec](run-spec.md#gate)).

## Overall row

The counts are summed. `pass_rate` is the mean of the per-case pass rates over the cases with at least one counted trial (`cases_with_trials` says how many), so every case weighs the same, as in the pass@k and pass^k means; at k = 1, once every case has a counted trial, it equals the mean pass@1 and pass^1. `pooled_pass_rate` and `ci95` pool all counted trials of all cases (the `pooled:` line of the table); the interval is a binomial interval for one common rate, is descriptive only and is not used by the gate (see [Limits](limits.md#statistics)). pass@k and pass^k are the mean over the cases that have a value for that k (`cases_covered` says how many).

Mean and pooled rate differ when cases have different numbers of counted trials. For the matrix `{"a": "PPPPPPPPPP", "b": "F"}` the mean pass rate is 0.5 and the pooled rate 10/11 = 0.909; with `error_policy: exclude` errored trials make the counts uneven in the same way.

## From ADK or Inspect logs

There are no converters yet. Build the neutral matrix yourself: one row per case, one entry per run (ADK) or epoch (Inspect), in order, as a string of `P`, `F`, `E`, `T` or a list of booleans or outcome names (`passed`, `failed`, `errored`, `timed_out`). Booleans must be JSON `true` or `false`: a number such as a process exit code `1` is refused (422, exit 2), never read as `true`. Then call `reliability-runner score` or `POST /score`.

```json
{"matrix": {"cancel_order": "PPFPP", "change_address": [false, true, false, false, true]}, "k": [1, 3]}
```

`examples/matrix.json` holds five trials per case of the example agent: `PPPPP`, `PPFPP`, `FPFFP`, `FFFFF`. Its score is shown in [CLI](cli.md#score).
