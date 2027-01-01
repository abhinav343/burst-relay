output "address" {
  value = azurerm_public_ip.relay.fqdn
}

output "ssh" {
  value = "${local.user}@${azurerm_public_ip.relay.fqdn}"
}

output "backup_url" {
  description = "For BACKUP_URL in .env."
  value       = "${azurerm_storage_account.backups.primary_blob_endpoint}${azurerm_storage_container.backups.name}"
}
