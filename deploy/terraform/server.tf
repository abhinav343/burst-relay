locals {
  user = "relay"
  # The only ways in. Everything else is refused by Azure's own last rule.
  ports = { ssh = 22, http = 80, https = 443 }
}

resource "azurerm_resource_group" "relay" {
  name     = var.name
  location = var.location
}

resource "azurerm_virtual_network" "relay" {
  name                = var.name
  location            = azurerm_resource_group.relay.location
  resource_group_name = azurerm_resource_group.relay.name
  address_space       = ["10.20.0.0/24"]
}

resource "azurerm_subnet" "relay" {
  name                 = "server"
  resource_group_name  = azurerm_resource_group.relay.name
  virtual_network_name = azurerm_virtual_network.relay.name
  address_prefixes     = ["10.20.0.0/27"]
}

resource "azurerm_network_security_group" "relay" {
  name                = var.name
  location            = azurerm_resource_group.relay.location
  resource_group_name = azurerm_resource_group.relay.name
}

resource "azurerm_network_security_rule" "in" {
  for_each                    = local.ports
  name                        = each.key
  priority                    = 100 + index(keys(local.ports), each.key)
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_address_prefix       = "*"
  source_port_range           = "*"
  destination_address_prefix  = "*"
  destination_port_range      = each.value
  resource_group_name         = azurerm_resource_group.relay.name
  network_security_group_name = azurerm_network_security_group.relay.name
}

resource "azurerm_subnet_network_security_group_association" "relay" {
  subnet_id                 = azurerm_subnet.relay.id
  network_security_group_id = azurerm_network_security_group.relay.id
}

resource "azurerm_public_ip" "relay" {
  name                = var.name
  location            = azurerm_resource_group.relay.location
  resource_group_name = azurerm_resource_group.relay.name
  allocation_method   = "Static"
  sku                 = "Standard"
  domain_name_label   = var.name
}

resource "azurerm_network_interface" "relay" {
  name                = var.name
  location            = azurerm_resource_group.relay.location
  resource_group_name = azurerm_resource_group.relay.name
  ip_configuration {
    name                          = "main"
    subnet_id                     = azurerm_subnet.relay.id
    private_ip_address_allocation = "Dynamic"
    public_ip_address_id          = azurerm_public_ip.relay.id
  }
}

resource "azurerm_linux_virtual_machine" "relay" {
  name                            = var.name
  location                        = azurerm_resource_group.relay.location
  resource_group_name             = azurerm_resource_group.relay.name
  size                            = var.size
  network_interface_ids           = [azurerm_network_interface.relay.id]
  admin_username                  = local.user
  disable_password_authentication = true
  custom_data                     = base64encode(templatefile("${path.module}/cloud-init.yaml", { user = local.user }))

  admin_ssh_key {
    username   = local.user
    public_key = var.ssh_key
  }

  # A 64 GB disk of this kind is free in the first year.
  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "Premium_LRS"
    disk_size_gb         = 64
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }

  identity {
    type = "SystemAssigned"
  }

  # The database is on this disk. Terraform must not replace the server because
  # Ubuntu has a new image or because the first-start file was edited.
  lifecycle {
    prevent_destroy = true
    ignore_changes  = [custom_data, source_image_reference]
  }
}
