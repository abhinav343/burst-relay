resource "random_string" "account" {
  length  = 8
  upper   = false
  special = false
}

resource "azurerm_storage_account" "backups" {
  # At most 24 small letters and digits, and not used by anyone else in Azure.
  name                            = "${substr(replace(var.name, "-", ""), 0, 16)}${random_string.account.result}"
  location                        = azurerm_resource_group.relay.location
  resource_group_name             = azurerm_resource_group.relay.name
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false

  blob_properties {
    # Also covers a file that is written over.
    delete_retention_policy {
      days = 7
    }
    container_delete_retention_policy {
      days = 7
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "azurerm_storage_container" "backups" {
  name                  = "backups"
  storage_account_id    = azurerm_storage_account.backups.id
  container_access_type = "private"
}

resource "azurerm_storage_management_policy" "backups" {
  storage_account_id = azurerm_storage_account.backups.id
  rule {
    name    = "delete-after-30-days"
    enabled = true
    filters {
      blob_types   = ["blockBlob"]
      prefix_match = ["${azurerm_storage_container.backups.name}/"]
    }
    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 30
      }
    }
  }
}

# The server signs in as itself, so there is no key to keep or to leak.
resource "azurerm_role_assignment" "backups" {
  scope                = azurerm_storage_container.backups.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_virtual_machine.relay.identity[0].principal_id
}
