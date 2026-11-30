# Phase 12 network contract

## Network paths

The VPC uses two configured Ohio Availability Zones. Application and data workloads use private subnets without public IP assignment. Application subnets can receive default routes through one NAT gateway per AZ only when `enable_nat` is explicitly enabled; data route tables have no NAT route. Public subnets host the NAT gateways and internet gateway route, not application tasks or databases. Interface endpoints are opt-in through `enable_interface_endpoints` and use private DNS.

When enabled, the six base interface endpoint services are ECR API, ECR Docker, CloudWatch Logs, Secrets Manager, SQS, and S3 Vectors. When EMR is also enabled, a seventh endpoint provides regional STS PrivateLink for the retained bootstrap's `GetCallerIdentity` check. The shared endpoint security group admits TCP 443 from the ECS task security group and, through the EMR rules in `emr.tf`, the EMR primary and core security groups. VPC DNS resolver traffic uses the VPC-provided resolver and is not represented by a security group rule. Endpoint policies filter requests but do not grant identity permissions.

The STS endpoint policy permits only `sts:GetCallerIdentity` for the account's `${local.name}-emr-ec2` role. It adds no `AssumeRole` permission. Counts are seven when interface endpoints and EMR are enabled, six when only interface endpoints are enabled, and zero when interface endpoints are disabled. EMR requires interface endpoints by a Terraform precondition. Public documentation describes creating an STS interface endpoint and using regional STS requests; it does not prove intended-account regional endpoint availability, DNS behavior, or connectivity.

The S3 and DynamoDB gateway endpoints are routed from private application and data route tables. ECS task egress permits TCP 443 only to each endpoint's AWS-managed prefix list. This enables S3-backed ECR image layer downloads and DynamoDB calls without adding broad internet CIDR egress. The S3 gateway endpoint policy remains at its AWS default so it does not accidentally block the regional ECR `starport` layer bucket; workload IAM policies remain responsible for scoping application object access.

Neptune ingress is TCP 8182 from the ECS task security group. ECS task-to-task traffic is TCP 8080 for the current internal service contract. No database endpoint is public. The EMR cluster uses the dedicated primary, core, and service-access security groups in `emr.tf`; the former generic EMR group and its duplicate rules have been removed. EMR's own S3 gateway, interface endpoint, and inter-group rules remain defined in `emr.tf`.

## S3 Vectors endpoint policy

AWS documents the regional S3 Vectors interface endpoint service as `com.amazonaws.<region>.s3vectors`, with PrivateLink and private DNS support. The endpoint is part of the existing opt-in interface endpoint set. Its endpoint policy filters access to the five configured index ARNs and to the vector reader and ingestion writer role principals in this account. The reader receives QueryVectors/GetVectors; the writer receives PutVectors/GetVectors. GetIndex and GetVectorBucket are included for those same principals against the vector bucket resource. No index creation/deletion, bucket creation/deletion, or provisioning permission is granted by this endpoint policy. It is an endpoint filter and does not grant identity permissions; the role identity policies continue to determine effective access.

S3 Vectors is accessed on HTTPS TCP 443 through the interface endpoint and private DNS. Its interface endpoint security group accepts traffic only from the task security group. Runtime permission remains limited by the role policies to the actual configured vector indexes. An external model provider is still unavailable through these routes; this network configuration does not add arbitrary internet egress or establish model-provider connectivity.

## Evidence

The following local snapshots were collected from official AWS documentation. Their SHA-256 hashes bind the source copies used for this contract:

| Snapshot | Official source | SHA-256 |
| --- | --- | --- |
| [`s3vectors-privatelink.html`](../../../target/phase12-local-20261118/official-docs/s3vectors-privatelink.html) | https://docs.aws.amazon.com/AmazonS3/latest/userguide/privatelink-interface-endpoints.html | `424f7da1c6ec5eaf94e0aeF4cbe3889191c0ae4e81b16f7fd54ec5a8fceba94f` |
| [`ecr-private-endpoints.html`](../../../target/phase12-local-20261118/official-docs/ecr-private-endpoints.html) | https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html | `cb102a5b9eb19afb133d69a688a7f58d986d9ab4f95d7857becde4da3a07f5c8` |
| [`gateway-s3-security.html`](../../../target/phase12-local-20261118/official-docs/gateway-s3-security.html) | https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html | `b2671753a5abfb0db0c711531eb23528465b00e3a03120ef9acaf21ba55752e6` |
| [`sts-private-endpoint.html`](../../../target/phase12-local-20261118/official-docs/sts-private-endpoint.html) | https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sts_vpc_endpoint_create.html | `83ea6e1727e45c2580dca7f72ecf2ebc26440a85aaae77c6c77c61d7e81fa1c8` |

The S3 Vectors snapshot documents the service endpoint and private DNS behavior. The STS snapshot documents creating an interface endpoint and using the matching regional STS endpoint. The ECR endpoint snapshot documents the S3 regional `prod-<region>-starport-layer-bucket` dependency for image layer retrieval. The gateway endpoint snapshot documents S3 gateway endpoint behavior. The endpoint prefix lists are resolved by AWS and referenced directly by security group rules; no static IP ranges are copied into this configuration.

These sources establish documented service paths, not live endpoint health, AWS account permissions, successful DNS resolution, or production application connectivity. No AWS calls or runtime network checks are part of this local configuration.
