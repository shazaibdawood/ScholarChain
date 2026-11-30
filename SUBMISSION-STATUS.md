# Submission status — November 30, 2026

**Partial project submission; full professor requirements remain incomplete.**

- Teams Course project: repository URL turned in; UI displayed November 30 at 4:01 PM (timezone not labeled). No grade or instructor acceptance is inferred.
- Actual AWS Plan30: nine Hadoop jobs succeeded; Spark was not submitted.
- Actual AWS Plan31: all seven app images published and read back; Terraform apply succeeded (3 added, 1 changed, 3 destroyed); 204 post-state resources verified. The first runtime attempt refused before ECS calls. The corrected unused task subsequently ran once: health/readiness200, unauthorized metrics401/authorized200, exit0, and terminalSTOPPED. The controller rejected valid DEPROVISIONING after app completion; its failure remains preserved. This is a synthetic health/auth smoke test, not the integrated application.
- Reproducible code-and-fixture checkpoint `671d7bb` passed fresh-clone offline compile. Historical local qualification has a separately identified source revision.
- A captioned silent backup video is published at `demo/ScholarChain-demo-captioned.mp4`; the student's recorded narration remains pending. No further AWS execution is planned after the final Plan31 attempt.
- Actual gross billing remains unknown; $25 gross ceiling, controls, and existing retention terms remain unchanged. No cleanup completion is claimed.

See [final report](reports/final-report.md) and [evidence map](reports/FINAL-EVIDENCE-MAP.md).

## Additional verified work

- [AWS health/auth task proof](submission/evidence/aws-synthetic-health.public-safe.v01.json) and [estimated cost observation](submission/evidence/cost-observation.public-safe.v01.json).
- [Real bounded scholarly cohorts and independent graph-reference calculation](demo/data/README.md).
- [Proven local generation-model setup](demo/LOCAL-MODEL-SETUP.md).
- The real integrated local query and two-executor Spark run are in progress; no success is asserted until terminal evidence is available.
