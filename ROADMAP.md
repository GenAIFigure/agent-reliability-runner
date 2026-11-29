# Roadmap

Planned work, in order of priority. There are no dates; an item moves up when it is started. The current limits are in [docs/limits.md](docs/limits.md); a change that touches the API or the run spec is announced in the [CHANGELOG](CHANGELOG.md) first.

## Now

- Publish 0.1.2: the first GitHub release with the sdist and the wheel, built by the release workflow from the tag.
- First runs of every workflow on GitHub: CI on Python 3.12 and 3.13, the Compose smoke test, the example workflow, the dependency audit, the image scan, CodeQL and OpenSSF Scorecard. Fix what they find.

## Next

- Close the admission windows: a run created for a client that disconnected during the store write, and a run whose `POST /runs` answer was lost, are queued without the client knowing their id. Give the client a way to find and cancel such a run without `GET /runs`.
- A memory limit for the evaluation workers, next to the time limit they have.
- Fairness between runs in the evaluation pool, so hostile patterns in one run cannot keep the workers busy for the others.
- Pin the build backend and its dependencies by hash, not only by version.

## Later

- An OS-level boundary for command targets (a sandbox or a container per trial), so a descendant that leaves the process group cannot outlive the trial and the allowlist is not the only control.
- Answer a busy evaluation pool at submit time with 503 instead of 422.
- Let the CLI accept a run view with fields added by a newer server, while it keeps checking every field it knows.
- More than one server process per database, for horizontal scaling.
