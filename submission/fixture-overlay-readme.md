# Selected public test fixture overlay

This directory records a narrowly selected set of historical fixture bytes restored at their original repository paths to support identified test inputs. `fixture-overlay-manifest.json` binds all 63 files to the qualified source commit, original Git blob IDs and modes, byte lengths, and SHA-256 values. The files are limited to selected Phase 3/4/6/8 synthetic or derived data and control records; no execution logs, prompts, reviewer artifacts, run reports, raw state, credentials, or full run history are included.

The bounded credential/private-key scan found no matches in the selected bytes, including decompressed graph fixtures. This does not prove absence of sensitive information; the small derived bibliography sample and model execution receipts still require human publication review.

Other historical fixtures remain omitted. A few replay and test paths are still unavailable, so this overlay is not evidence that `sbt check` or full historical replay passes from a fresh clone. No build/test result is asserted.
