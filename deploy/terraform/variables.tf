variable "subscription_id" {
  description = "The Azure subscription that pays for this."
  type        = string
}

variable "name" {
  description = "Name for everything here. It is also the first part of the web address, so it must be free in your region."
  type        = string
  default     = "burst-relay"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,38}[a-z0-9]$", var.name))
    error_message = "Use 3 to 40 small letters, digits and hyphens, starting with a letter."
  }
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "centralindia"
}

variable "size" {
  description = "Kind of server. In the first year of an Azure account this one is free for 750 hours a month."
  type        = string
  default     = "Standard_B2ats_v2"
}

variable "ssh_key" {
  description = "Your public SSH key, the whole line from the .pub file. There is no password to sign in with."
  type        = string
  validation {
    condition     = can(regex("^ssh-(ed25519|rsa) ", var.ssh_key))
    error_message = "This must be a public key: one line that starts with ssh-ed25519 or ssh-rsa."
  }
}
