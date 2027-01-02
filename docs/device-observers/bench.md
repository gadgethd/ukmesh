# UK Mesh DEV bench record

**Blank worksheet. No physical checks have been signed off.** Keep a separate
copy for each device and trial. Follow the [qualification order](qualification.md#open-bench-and-real-time-gates)
and the [operator runbook](runbook.md). Use an isolated, authorised DEV bench.
Record UTC times, a pseudonymous bench label and references to redacted
evidence. Do not record passwords, key material, account handles, coordinates,
session IDs, raw packets, serial logs or tokens.

## Physical board

| Field | Record |
| --- | --- |
| Date, tester reference and bench label | |
| Printed model, flash size and display | |
| Git tree, setup revision and SHA-256 | |
| Browser, OS and serial adapter | |
| Antenna fitting, cable and power supply | |
| Backup checked and destructive setup explicitly approved | |

Mark each row **pass**, **fail**, **blocked** or **untested**. Describe any
unexpected write, difference in readback, interruption or cleanup needed.

| Test | Result | UTC and evidence |
| --- | --- | --- |
| Printed model and flash size match. Wrong model or protected target refused before writing. | | |
| Guide matches antenna, port orientation, buttons, reset and actual display capability. | | |
| Flash digest verified. Fresh serial selection and full identity check after boot. | | |
| UK radio profile, duty cycle, power mode, location and region read back as expected. | | |
| Wi-Fi off and remote branches skip reporting. Wi-Fi on produces an address and synchronised clock. | | |
| USB proof succeeds. Reused challenge, mismatched identity and unauthorised owner fail. | | |
| One password saved privately. Login works. Second delivery fails. Reflashing cannot reset the account. | | |
| MQTT slot 1 uses signed authentication. Other slots unchanged. No owner password sent to USB. | | |
| Valid TLS, signed login, fresh online status, TX and live RX observed separately. | | |
| Broker restart requires fresh proof. Revocation disconnects and prevents a new session. | | |
| Interrupted setup resumes safely. An uncertain write leads to verification only. | | |
| Qualified newer app and exact layout confirmed before protected update. | | |
| Clean and interrupted update preserve identity, settings, trust, prior app, factory and non-target partitions. | | |

Use isolated test endpoints. For each negative TLS case, record only the
handshake result and the count of MQTT CONNECT frames. Any credential
transmission on a failed handshake blocks the board.

| TLS case | Handshake result | CONNECT count | UTC and evidence |
| --- | --- | ---: | --- |
| Correct hostname and current trusted chain | | | |
| Wrong hostname | | | |
| Expired certificate | | | |
| Untrusted chain | | | |
| Time unavailable | | | |

## Uninterrupted real-time assessment

Use a fresh, privately reporting device. Test interruptions and revocation
in a different session from this trial. Do not adjust clocks or inject
synthetic traffic. Record aggregate counts and times only.

| Milestone | UTC or value | Evidence |
| --- | --- | --- |
| Two independent eligible witness owners confirmed, candidate owner excluded | | |
| First genuine RX (T0) | | |
| End of first half-open window (T0 + 24 elapsed hours) | | |
| End of matching allowance (T0 + 24 hours + 30 seconds) | | |
| Signed and legacy reference data complete through that instant, no gaps | | |
| Worker decision time and policy version | | |
| Distinct IDs / corroborated IDs / independent owners / distinct elapsed-hour buckets | | |
| Number of serious unresolved flags, storage losses and service interruptions | | |
| Private traffic appeared in zero public sinks. Legacy ingestion continued. | | |
| Actual decision, reason and next assessment if extended | | |
| If approved, first fresh public RX and scheduled witness eligibility | | |
| Reviewer reference, remaining gates and next action | | |

An extension on a quiet network is a valid workflow outcome. A gap in
the clock, witness coverage or service continuity makes this trial incomplete.
Keep that record and start a fresh uninterrupted trial.
