# Phase 15 runtime stop candidate

This source-only candidate provides a bounded Windows CLI adapter in
`runtime_stop_cli.py` and the retained protocol/effect-port description in
`runtime_stop.py`. Development and regressions were offline. No AWS CLI, SDK,
credentials, account, Terraform operation, network test, or paid mutation was
run.

## Invocation and binding

The request JSON binds the exact actually approved runtime inventory and
lifecycle decisions. Its canonical `approvalSha256` covers all request fields
except itself and must match the separately supplied `--approval-sha256`.
The request also binds expiry, exact STS ARN/UserId, account `001531385091`,
profile `scholarchain-readiness`, region `us-east-2`, runtime executable and
helper paths/hashes, actual ownership tag keys/values, and exact resource IDs.
The Windows adapter binds both the adopted `bounded-command.py` source and its
exact neighboring `windows-runtime-context.py`; it calls the bounded helper's
`_native_windows_run` API for every native child. The helper uses suspended
child creation and Job Object containment with bounded output and checked
cleanup. This route does not call `windows-plan.py` `_capture` or add a second
Win32 process-containment implementation.
The Phase 6 `bound_watchdog.py` wrapper also imports its parent-level
`scripts/phase6/emr/watchdog.py`; the request binds that transitive source and
SHA-256, validates the exact path relationship, and checks its hash before
import and before every mutation. Include this file in source review.
The hash binds a future human-reviewed approval record; it does not create or
claim approval by itself. Validate-only makes zero AWS calls.

Execution is Windows-only. It rechecks exact request/helper hashes and fresh
caller identity before inventory or mutation. An EMR-disabled request must
explicitly contain `enabled:false`, null cluster ID, empty steps, and no
termination-protection approval; it causes zero EMR calls. Enabled EMR scope
contains exact cluster and step IDs from the reviewed inventory. The exact
admission service is scaled to zero immediately after autoscaling suspension,
then the other six owned services are scaled down. At most two private
operator/loader tasks are accepted. Endpoint deletion requires the exact
reviewed endpoint list, a matching durable-evidence receipt, and both explicit
lifecycle flags (`--confirm-endpoint-deletion` and matching confirmation
hash). The reviewed list may contain zero through twelve new interface VPC
endpoints; existing gateway endpoints are excluded.

## Scope and behavior

Before mutation, the adapter inventories the seven exact services and probes
the exact scalable-target ID for each service. The approved autoscaling list
must exactly match the actual present targets and may contain zero through
seven entries; an unapproved target or an approved-but-absent target refuses
before mutations. No target absent from pre-mutation inventory is registered.
The inventory also includes service-owned task lists, typed private tasks,
optional EMR cluster/steps, Neptune cluster/tags, and explicitly listed
interface endpoints. Tag names/values come from the reviewed request and are checked
against observed resources; the adapter does not assume `RunId` or `Purpose`.
Only fixed whitelisted AWS CLI argv templates are available. They suspend
only approved actual autoscaling targets, scale nonzero services to zero,
stop private tasks, cancel active exact EMR
steps, optionally disable termination protection when separately authorized,
terminate the exact EMR cluster, stop Neptune, and conditionally delete the
approved endpoints.

Service drains and EMR termination have bounded polls. `CANCEL_PENDING` is
observed without recanceling. `TERMINATED_WITH_ERRORS` counts as compute
terminal and is separately recorded as a workload error. A service-drain or
EMR polling timeout does not prevent independent Neptune shutdown; it yields
an incomplete result and blocks endpoint deletion. Neptune uses the `neptune`
CLI namespace. Its conservative auto-restart bound is seven days from this
route's UTC stop request, not an asserted observed restart time. If Neptune
was already stopping or stopped, prior stop time is unknown and no deadline is
fabricated.

All unrelated data and control resources are excluded: S3, DynamoDB, vectors,
ECR, KMS, Secrets Manager, evidence, Terraform state, and existing S3/DynamoDB
gateway endpoints. State is never read, edited, or unlocked. AWS CLI retries
are one attempt. Bounds are 900 seconds elapsed, 400 calls, 2 MB captured
output, per-call timeout, and fixed polling ceilings. Unknown mutation outcomes
are not retried. A single uncertain resource mutation is recorded while the
route attempts other prevalidated, independently authorized service and
billing-stop actions. Global authority, identity, source-integrity, expiry,
and budget refusals still stop execution. Any uncertain dependency prevents
endpoint deletion and forces an incomplete nonzero result, even if later
inventory appears terminal. Before/after inventory and partial operation
records are returned.

The narrow future role requires caller identity; scoped ECS list/describe/tag/
stop/update; Application Auto Scaling describe/suspend; scoped EMR describe,
cancel, termination-protection and terminate only when enabled; Neptune
describe/tag/stop; and EC2 describe plus exact endpoint deletion only when
separately approved. Reconcile these against actual resource policies before
any future invocation. The route does not authorize itself or execute plans.

## Tests and genuine remaining bindings

Offline regressions use fakes against the real request validator, argv builder,
projector, and orchestration route. Run with:

```powershell
python -m unittest discover -s scripts/phase15/tests -v
```

They do not establish AWS compatibility, AWS authorization, live resource
ownership, shutdown evidence, or independent review. A future invocation must
bind the actually adopted and reviewed Phase 12 capture helper, AWS CLI,
Phase 6 helper sources, exact post-state resource IDs/tags, actual caller,
expiry, reviewed approval digest, evidence receipt, and explicit endpoint
deletion choice. Neptune stop must be separately approved through the actual
plan/lifecycle review. No live outcome is claimed here.

AWS behavior references: [Neptune stop command](https://docs.aws.amazon.com/cli/latest/reference/neptune/stop-db-cluster.html)
and [Neptune stop/start guide](https://docs.aws.amazon.com/neptune/latest/userguide/manage-console-stop-start.html).
