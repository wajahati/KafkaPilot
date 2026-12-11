# 5. Findings carry a kind and a rationale, not a confidence number

Status: accepted

**Context.** A number such as 0.87 looks precise and cannot be justified by deterministic rules. A model that reads
the output may also repeat it as fact.

**Decision.** Each finding is a `ConfirmedObservation` (measured) or an `InferredExplanation` (consistent with the
measurements, not proven). It states why it holds, what would settle open questions (`missingEvidence`), and how to
verify a fix. Reports list evidence gaps so silence is not read as health.

**Consequences.** Inferences are few and explicit (downstream dependency bottleneck, retention estimate). Thresholds
are configuration and can be tuned per workload.
