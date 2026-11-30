# Phase 5 source fixture

`phase4-source-manifest.json` points at the accepted Phase 4 graph export. The
candidate records are intentionally read from that immutable accepted output;
this directory does not copy or synthesize them. Tests fail when the accepted
source path, snapshot, candidate counts, or recorded part digests are absent.
