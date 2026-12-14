output "instance_id" {
  value = aws_instance.e1.id
}

output "connect" {
  value       = "aws ssm start-session --region ${var.region} --target ${aws_instance.e1.id}"
  description = "접속 명령 (SSH 아님)"
}

output "auto_terminate_after_hours" {
  value = var.max_hours
}
