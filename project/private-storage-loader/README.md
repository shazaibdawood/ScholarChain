# Private storage loader build profile

This carrier is proposed for `project/private-storage-loader/`; it is not installed in the checkout and nothing here is staged or committed. It makes the private loader package recipe reproducible from parameters while preserving the selected source component hashes and the qualified 8ed base image as separate bindings.

## Inputs

- Clean repository root containing the canonical source paths in `build-profile.json`.
- Existing local JDK 17.0.20.1 tar archive with the pinned SHA-256 in that profile.
- An existing cache seed volume containing the pinned SBT 1.11.7 launcher, repositories, compiler boot, and cached dependencies. Full offline builds require this input. The script mounts this source read-only and copies it into a newly created task-owned output-labelled Docker volume. It never writes to or deletes the seed volume. The owned volume name must be fresh and absent; the script creates it with owner, purpose, and output-tag labels and records the ownership receipt. It is retained after success or failure.
- Existing local pinned builder image and qualified production base image, each checked against its exact image ID. Docker build and compile run with networking disabled; dependency downloads are not allowed.
- An output directory outside the repository root. The build refuses a nonempty output directory.

## Run

From any checkout path, pass explicit locations and identities:

```powershell
python project/private-storage-loader/build.py `
  --repo-root <clean-checkout> `
  --output-dir <private-output-directory> `
  --component-source-commit f9e969fec02047b9bafccfe0718f57f0f97b9f6a `
  --expected-checkout-head <actual-clean-checkout-commit> `
  --expected-checkout-tree <actual-clean-checkout-tree> `
  --base-app-commit 8edcd46c5dde47e29226bbf38a9de9515f5ffea1 `
  --base-image scholarchain:phase13-production-8edcd46c5dde-49ecb766c45d `
  --expected-base-image-id sha256:729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8 `
  --builder-image scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613dbd6a043bf `
  --expected-builder-image-id sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613dbd6a043bf `
  --jdk-archive <pinned-JDK-archive> `
  --owned-cache-volume <fresh-task-owned-cache-volume-name> `
  --cache-seed-volume <existing-cache-volume-to-copy-read-only> `
  --image-tag <local-candidate-tag>
```

Use `--plan-only` to validate the selected component source hashes and inspect the resolved plan without running Docker, writing output, compiling, packaging, or building an image. Plan-only mode records the expected actual checkout identity but does not query Git; full build mode requires matching `HEAD`, `HEAD^{tree}`, and an empty `git status --porcelain=v1 --untracked-files=all` before and after compile. This actual build-source identity is recorded separately from the selected component source commit and its three file hashes. `--aws-classes` and `--main-classes` override the two compiled class roots in the repository. `--compile-timeout-seconds` can lower the compile bound; it cannot exceed 900 seconds.

The focused policy checks are kept outside the runtime carrier in the task evidence folder and run with `python evidence/check_recipe05.py`. They use a temporary local Git fixture and mocked Docker volume calls; they do not call Docker, compile, build an image, or invoke AWS.

The normal run requires a cache seed volume and performs, in order: canonical-LF source hash checks; clean checkout identity verification; creation of a fresh labelled task-owned cache volume and read-only seed copy; local image/JDK/SBT preflight; the existing `storage/StorageAwsContract/compile` target in a pinned network-disabled container; a second clean checkout identity verification; hash checks for only the finite production class list in `class-inventory.csv`; thin-JAR assembly from those classes; and a network-disabled local derivative image build. It does not run tests, invoke AWS, push an image, or claim an ECR digest.

The 20 compiled class hashes and driver JAR reference hash bind to the actual 03 artifact. ZIP metadata timestamps may differ on a later clean build, so each build receipt records its actual JAR hash and compares class bytes to the finite inventory. The selected component source commit is not a claim that the full checkout was qualified at that revision. The base app remains independently identified as commit 8ed and image ID `sha256:729d…`.

The runtime entrypoint is copied byte-for-byte from candidate 03. It accepts exactly the read-only mounted request path `/opt/scholarchain/production/loader/input/request.json`, enforces the 1 MiB limit, disables HTTP retries through documented JVM flags, and selects only `PublishedStorageLoaderMain`.
