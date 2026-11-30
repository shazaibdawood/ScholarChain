# /experiment
Responsible: experiment-engineer. Inputs: approved hypothesis, frozen manifest, budget, metrics. Bounds: `experiments/**` and `load-tests/**`; no production algorithm edits. Approvals: human for expensive/live runs. Verify reproducible configuration and immutable raw outputs; on budget, provenance, or runtime failure stop and report; include null results.
