# DBLP native-work cohort preparation

The maintained utility is datasets/campaign/prepare_native_supported_cohorts.py. It reuses the sibling dblp_qualification.py transform for bounded decompression, source record scanning, XML sanitation, and projection rules.

To prepare the exact 10,000 and 50,000 nested cohorts, supply an existing local gzip prefix, its verified byte length and SHA-256, and an absent output directory:

    python datasets/campaign/prepare_native_supported_cohorts.py --input-prefix path/to/source-prefix.gz --input-bytes 16777216 --input-sha256 62d59ff664ae15fdf4a3dfb0a64b4e1e2559642198477b09555d92658ca07c2f --output-dir path/to/new-output

The utility makes no network or AWS calls. It pins the sibling transform SHA-256 to 29abd0cb2189953144b87bc43b1a937c3138bcfefc9d1ec6fb092df7b8abe877 and refuses changed bytes. Its limits are 16 MiB compressed, 128 MiB decompressed, and 160,000 scanned records. The scan cap extends the earlier local 80,000-record bound in memory only.

Selection uses the pinned project predicate: original key, nonempty title, 1–256 author elements, projectable XML, and distinct keys. It deterministically orders by SHA-256 of the original DBLP key and emits a nested 10K/50K pair. The unsupported data root is excluded. The reader/parser recognizes www; the existing project predicate excludes that non-work/profile category.

The fresh output directory contains selected.xml and projection.json for each cohort plus a local-only manifest. No rendered chunks, vectors, future S3 bindings, fixture-fit proof, or publication are produced.

Run the focused dataset tests with:

    python -B datasets/campaign/test_prepare_native_supported_cohorts.py

To run the optional frozen-prefix reproduction case, set SCHOLARCHAIN_DBLP_PREFIX and SCHOLARCHAIN_DBLP_FROZEN_DIR to the local source prefix and frozen cohort directory. Without those local evidence paths, the focused synthetic tests still run and the data-dependent reproduction case is skipped. The frozen-prefix test previously reproduced all four recorded artifact hashes.
