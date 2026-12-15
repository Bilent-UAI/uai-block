# UAI-BLOCK — pre-execution authorisation broker for AI agents

A small reference implementation of one idea: **an AI agent may request an action; it may
not perform it without authority, and the operating system rather than the agent enforces
the difference.**

Status: **research prototype**, not production software. No independent validation yet.
The limitations are listed below and are as much part of the project as the code.

Archived release: https://doi.org/10.5281/zenodo.23972909

---

## What this is

A broker runs as its own unprivileged account and listens on a Unix domain socket. An
agent — a different account — can connect and ask. The broker checks the request against
a narrow policy (one resource, one operation), requires a fresh single-use nonce and a
timestamp inside a short window, parses the request as strict JSON, and only then reads
the protected resource. The agent never holds the file's credentials, so reaching the
resource directly does not work either.

| The agent tries to… | Result |
|---|---|
| read the protected resource through the broker | content returned |
| repeat the same request | `DENIED` (single-use nonce) |
| use an old timestamp | `DENIED` |
| name an unknown resource | `DENIED` |
| read the file directly, without the broker | operating system refuses |
| connect to the broker as an unauthorised account | operating system refuses |

## What it is **not**

- It does not detect crime. It checks authority, not content.
- It cannot stop a state, an army or an organisation from misusing AI. No software can.
- It does not identify deepfakes, cloned voices or generated media.
- It does not monitor AI activity globally. It handles one narrow class of action.
- It is not audited, not production-ready, and not a compliance guarantee.

## Known limitation: the retry gap

A broker can prevent the same *permit* from being used twice. It cannot prevent the same
*action* from being attempted twice: a fresh permit is legitimate, and the broker has no
memory of the action. `outcome_ledger.py` explores a partial answer — an idempotency key
carried by the action and a persistent outcome record (`PENDING`, `EXECUTED`, `FAILED`,
`UNKNOWN`). It closes the gap only as far as the caller reuses the key.

Other limits are written down in the threat model in the archived package: root
compromise, a second path to the resource, clock manipulation, audit tampering.

## Run it

Python 3.10 or later, standard library only, no installation.

```bash
python run_demo.py
python -m unittest discover -s tests -v
python scenarios/run_fixture.py
python scenarios/run_retry_experiment.py
```

Expected: 34 tests pass; the demo runs 8 scenarios; the retry experiment prints the
difference between broker-only and broker-plus-ledger.

## Layout

```
broker.py            request validation, policy, decision
nonce_store.py       persistent single-use nonces
client.py            minimal client
run_demo.py          end-to-end demonstration
outcome_ledger.py    idempotency keys and outcome states (v1.3 addition)
tests/               34 automated tests
scenarios/           declarative fixture + retry experiment
results/             captured outputs (evidence)
```

## Licence

MIT. See `LICENSE`.

## Contact

Bilent Ozturk · bilent.oztrk@gmail.com · independent researcher, Belgium
