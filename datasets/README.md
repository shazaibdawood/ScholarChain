# Dataset package

The package is stdlib-only and has two states: structural planning and release-ready acquisition. `dataset-manifest.yaml` is JSON syntax (valid YAML 1.2) and contains no invented snapshots, checksums, buckets, or records.

## Bounded acquisition

Each command enforces a 256 KiB response/range cap, a 1 MiB output/decompression cap, four records, request/total time limits, atomic promotion, and source/output hashes. It never downloads a full archive.

```text
python datasets/scripts/acquire_samples.py --dataset dblp --output datasets/samples/acquired
python datasets/scripts/acquire_samples.py --dataset openalex --output datasets/samples/acquired
python datasets/scripts/acquire_samples.py --dataset crossref --output datasets/samples/acquired
python datasets/scripts/acquire_samples.py --dataset orcid --orcid-id 0000-0003-0655-7347 --output datasets/samples/acquired
python datasets/scripts/sync_manifest.py
python datasets/scripts/validate_manifest.py --release
```

DBLP uses a bounded `HTTP 206` range against the official gzip dump, validates `Content-Range`, decompresses with zlib without resolving a DTD, and emits only the first four complete publication elements. The result is deliberately a bounded prefix, not a completed archive or representative snapshot. The compressed range hash and extracted-output hash are recorded separately; the manifest distinguishes the compressed raw source from the uncompressed XML projection. API `Content-Length` may be absent, but streaming caps still apply. `--refresh` is required to request a new sample when a matching valid local sample and descriptor already exist.

`validate_manifest.py` without `--release` checks the manifest structure. The release mode fails while any mandatory dataset is pending and verifies every promoted sample, descriptor, hash, byte count, record count, schema version, source ID/provenance and transformation lineage. `sync_manifest.py` only records observed fields from valid acquisition descriptors; it does not acquire data.

Successful refreshes are published as immutable `.generations/<dataset>/<run-id>/` bundles containing both the sample and descriptor. A same-directory atomic current-generation pointer is replaced only after both files are durable; interrupted refreshes therefore leave the previous valid generation selected. `sync_manifest.py` resolves that pointer and stages the prospective manifest in the manifest directory, validates it, and atomically replaces the manifest. Existing flat checked-in samples remain supported as immutable legacy acquisitions.

The checked-in files under `samples/synthetic/` are synthetic test inputs, not acquired scholarly records. The four bounded live samples under `samples/acquired/` are accompanied by source-native provenance descriptors and hashes. Re-running the four commands without `--refresh` reuses those valid files and prints `UNCHANGED`; it does not perform a network request. `sample_native.py` requires the parent descriptor, enforces the local 1 MiB read cap, and carries forward the parent retrieval URL, source IDs, retrieval timestamp and source run UUID.
