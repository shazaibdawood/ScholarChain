# /deploy
Responsible: deploy-engineer. Inputs: approved commit, Terraform plan, environment, smoke command. Bounds: execute approved scripts only; no authoring or ad hoc cloud mutation. Approvals: human plan and environment gate. Verify smoke and rollback readiness; on drift or failure stop, preserve evidence, and route to incident-responder.
