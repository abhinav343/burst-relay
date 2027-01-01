# Checks the plan with a made-up Azure. Needs no account: terraform test
mock_provider "azurerm" {}

variables {
  subscription_id = "00000000-0000-0000-0000-000000000000"
  ssh_key         = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIHxQnebFFBOes0jcDKndQWRgW++YFD4pT1BMHh6pCHcJ test"
}

run "only_three_ports_are_open" {
  command = plan
  assert {
    condition     = toset([for r in azurerm_network_security_rule.in : r.destination_port_range]) == toset(["22", "80", "443"])
    error_message = "Other ports are open, or one of the three is closed."
  }
  assert {
    condition     = length(distinct([for r in azurerm_network_security_rule.in : r.priority])) == 3
    error_message = "Azure refuses two rules with the same priority."
  }
}

run "no_passwords_and_no_public_backups" {
  command = plan
  assert {
    condition     = azurerm_linux_virtual_machine.relay.disable_password_authentication && azurerm_linux_virtual_machine.relay.admin_password == null
    error_message = "The server can be entered with a password."
  }
  assert {
    condition     = azurerm_storage_container.backups.container_access_type == "private" && !azurerm_storage_account.backups.allow_nested_items_to_be_public && !azurerm_storage_account.backups.shared_access_key_enabled
    error_message = "The backups are not private."
  }
}

run "stays_within_the_free_sizes" {
  command = plan
  assert {
    condition     = azurerm_linux_virtual_machine.relay.size == "Standard_B2ats_v2" && azurerm_linux_virtual_machine.relay.os_disk[0].disk_size_gb == 64 && azurerm_linux_virtual_machine.relay.os_disk[0].storage_account_type == "Premium_LRS"
    error_message = "The default server or disk is not one of the free ones."
  }
}

run "refuses_a_private_key" {
  command = plan
  variables {
    ssh_key = "-----BEGIN OPENSSH PRIVATE KEY-----"
  }
  expect_failures = [var.ssh_key]
}

run "refuses_a_name_azure_cannot_use" {
  command = plan
  variables {
    name = "Burst_Relay"
  }
  expect_failures = [var.name]
}
