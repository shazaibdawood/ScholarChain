output "vpc_id" {
  value = aws_vpc.run.id
}

output "subnet_id" {
  value = aws_subnet.public.id
}

output "availability_zone" {
  value = local.selected_az
}

output "route_table_id" {
  value = aws_route_table.public.id
}

output "s3_gateway_endpoint_id" {
  value = aws_vpc_endpoint.s3.id
}

output "bucket_name" {
  value = aws_s3_bucket.run.bucket
}

output "cluster_id" {
  value = try(aws_emr_cluster.phase6[0].id, null)
}

output "ebs_encryption_security_configuration_name" {
  value = try(aws_emr_security_configuration.phase6_ebs_encryption[0].name, null)
}

output "ebs_encryption_kms_key_arn" {
  value = try(aws_kms_key.phase6_ebs_encryption[0].arn, null)
}

output "service_role_arn" {
  value = aws_iam_role.emr_service.arn
}

output "instance_profile_name" {
  value = aws_iam_instance_profile.ec2.name
}

output "primary_security_group_id" {
  value = aws_security_group.emr_primary.id
}

output "core_security_group_id" {
  value = aws_security_group.emr_core.id
}

output "security_group_id" {
  value = aws_security_group.emr_primary.id
}
