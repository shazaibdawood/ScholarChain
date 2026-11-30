# Phase 4 bounded EMR smoke plan

`emr-smoke-run.sh` delegates to `emr_smoke.py`. Its default action validates locally and emits JSON; it never contacts AWS, reads credentials, uploads objects, or submits jobs.

The remote entrypoint is `edu.uic.scholarchain.hadoop.Phase4Main`. It receives exactly three arguments: config URI, SHA-256 of localized config bytes, and localized byte count. The strict JSON config must include:

```json
{"runId":"run-00000000-0000-4000-8000-000000000001","snapshot":"sample-1","dblpInput":"s3://example/in/dblp.xml","openAlexInput":"s3://example/in/openalex.json","crossrefInput":"s3://example/in/crossref.json","orcidInput":"s3://example/in/orcid.json","outputRoot":"s3://example/out","inputManifest":"s3://example/manifests/sample-1.json","dblpSidecar":"s3://example/sidecars/dblp.json","openAlexSidecar":"s3://example/sidecars/openalex.json","crossrefSidecar":"s3://example/sidecars/crossref.json","orcidSidecar":"s3://example/sidecars/orcid.json","schemaVersion":1,"featureVersion":"phase4-features-v1","policyVersion":"phase4-policy-v1","maxBlockSize":1000,"maxTeamSize":100,"partitions":4,"compression":true,"maxInputBytes":1000000,"maxRecords":1000,"maxRecordBytes":100000,"splitBytes":134217728,"observedAt":"2026-01-01T00:00:00Z","frameworkName":"yarn"}
```

Derive the digest and length in PowerShell:

```powershell
$bytes=[IO.File]::ReadAllBytes((Resolve-Path phase4-yarn.json))
$digest=(Get-FileHash phase4-yarn.json -Algorithm SHA256).Hash.ToLower()
```

Then run the offline validation:

```powershell
python scripts/emr_smoke.py --input s3://example/in/dblp.xml --output s3://example/out --snapshot sample-1 --run-id run-00000000-0000-4000-8000-000000000001 --jar s3://example/artifacts/hadoop-bundle.jar --main-class edu.uic.scholarchain.hadoop.Phase4Main --config-uri s3://example/config/phase4-yarn.json --local-config phase4-yarn.json --application-args-json (ConvertTo-Json @('s3://example/config/phase4-yarn.json',$digest,[string]$bytes.Length) -Compress) --region us-east-1 --release-label emr-7.6.0 --master-instance-type m5.xlarge --core-instance-type m5.xlarge --core-count 1 --partitions 4 --max-input-bytes 1000000 --max-records 1000 --runtime-minutes 10 --emr-hourly-usd 0.10 --ec2-hourly-usd 0.20 --max-cost-usd 1.00
```

The bundle has been locally reviewed as containing no Hadoop classes; a future EMR artifact must use the EMR Hadoop-provided classpath and compatible release. Human-approved execution must stage immutable object keys and checksums and verify S3/YARN compatibility; none of that has been executed.

Bounds are one master, 1–10 cores, 1–10,000 partitions, caller-supplied input byte/record limits, and a 1–120 minute deadline. Cost estimates cover EMR plus EC2 only, excluding storage, transfer, taxes, price changes, and termination lag.

Execution requires `--execute-cloud`, `SCHOLARCHAIN_HUMAN_APPROVED=YES`, explicit service and instance-profile roles, and an S3 log URI. The executor starts its deadline before cluster creation, bounds subprocess calls, polls state, and attempts cleanup on success, failure, timeout, or signal. Unknown create responses can prevent orphan cleanup. No cloud result is claimed.

The CLI shape follows the public [Amazon EMR create-cluster reference](https://docs.aws.amazon.com/cli/latest/reference/emr/create-cluster.html). `scripts/test_emr_smoke.py` mocks all AWS subprocesses and performs no network or credential access.
