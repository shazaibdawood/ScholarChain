# Committed-source model-free qualification

Use `committed_model_free_qualification.py` only after the repair has been
reviewed, approved, committed, and the fresh committed source has completed its
separately authorized check and production package stages. This procedure does
not run either stage. The previous qualification attempt ran **zero full
checks, zero packages, and zero runtime probes**.

Run the package stage and this procedure from the same clean checkout at the
approved repair commit. Supply the full commit hash as `--expected-commit` and
the production package manifest produced from that checkout. Its package
manifest binds source commit/content identity, source kind, artifacts, runtime
stages, image ID, and required image labels; the entrypoint validates that
binding before contacting Docker and inspects the exact image ID and labels
before creating probe containers. Do not reuse or relabel an image built from
another source identity.

`PHASE13_CANDIDATE_MANIFEST` must be unset. Any presence of that variable and
the legacy `--candidate-manifest` option are refused. A nonempty
`PHASE13_PRODUCTION_MANIFEST` must resolve to the same path passed explicitly.
The source must be clean and its `HEAD` must equal the required full commit.

Choose an existing safe output root outside the checkout and a fresh absolute
child path that does not yet exist. The entrypoint rejects paths outside that
root, reparse/symlink components, paths inside the source checkout, and an
existing destination. Keep receipts and logs for audit.

```powershell
$source = 'C:\path\to\clean-approved-checkout'
$commit = '<full-40-hex-approved-repair-commit>'
$manifest = 'C:\path\to\package-output\production-manifest.json'
$outputRoot = 'C:\path\to\phase13-probe-runs'
$output = Join-Path $outputRoot 'committed-model-free-01'
python -B (Join-Path $source 'scripts\phase13\committed_model_free_qualification.py') `
  --expected-commit $commit `
  --production-manifest $manifest `
  --output-root $outputRoot `
  --output $output
```

The entrypoint exercises image identity, missing-configuration refusal for all
seven roles, unknown-role refusal, configuration-source boundaries, and the
synthetic verification service's health/readiness, authentication, HTTP,
metrics, and bounded shutdown behavior. Its containers use the established
network-none, read-only root, bounded tmpfs, CPU, memory, and PID restrictions.
The monotonic 900-second budget limits helper child-command timeouts and
reserves 90 seconds for termination, the active container's teardown, and
receipt finalization. Earlier teardown time is already deducted from the same
deadline before later commands are bounded. Synchronous source validation,
hashing, and receipt filesystem operations have no independent hard OS timeout;
this budget alone does not prove a strict end-to-end wall-clock cap. Mocked
tests do not prove real wall enforcement. Any future qualification stage
remains subject to its separately required 900-second overall bound. Probe
failure receipts preserve the primary error if final receipt finalization also
fails.

This is not MiniLM/provider inference or model quality verification. It does
not download assets, call AWS, reach external services, package an image, run
full checks, deploy, or perform cloud cleanup. `network=none` is a container
setting, not a host-level network trace. No real runtime qualification is
authorized by this procedure description.
