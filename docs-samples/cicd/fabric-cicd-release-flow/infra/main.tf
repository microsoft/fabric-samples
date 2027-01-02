terraform {
  required_version = ">= 1.11, < 2.0"
  required_providers {
    fabric = {
      source  = "microsoft/fabric"
      version = "= 1.16.0"
    }
  }
  backend "azurerm" {}
}

variable "tenant_id" {
  type = string
}

variable "client_id" {
  type = string
}

variable "client_secret" {
  type      = string
  sensitive = true
  ephemeral = true
}

variable "capacity_id" {
  type = string
}

variable "developer_id" {
  description = "Object ID of the Microsoft Entra user who develops in Dev."
  type        = string
}

variable "organization_name" {
  type = string
}

variable "project_name" {
  type = string
}

variable "repository_name" {
  type = string
}

locals {
  # The developer works in Dev and only views Test and Prod.
  roles = {
    Dev  = "Contributor"
    Test = "Viewer"
    Prod = "Viewer"
  }

  # Fabric returns these names in lowercase.
  project    = lower(var.project_name)
  repository = lower(var.repository_name)
}

provider "fabric" {
  tenant_id     = var.tenant_id
  client_id     = var.client_id
  client_secret = var.client_secret
  use_cli       = false
}

resource "fabric_workspace" "sales" {
  for_each     = local.roles
  display_name = "Retail Sales - ${each.key}"
  capacity_id  = var.capacity_id
}

resource "fabric_workspace_role_assignment" "developer" {
  for_each     = local.roles
  workspace_id = fabric_workspace.sales[each.key].id
  principal = {
    id   = var.developer_id
    type = "User"
  }
  role = each.value
}

resource "fabric_connection" "azure_devops" {
  display_name      = "ado-retail-sales"
  connectivity_type = "ShareableCloud"
  privacy_level     = "Organizational"
  connection_details = {
    type            = "AzureDevOpsSourceControl"
    creation_method = "AzureDevOpsSourceControl.Contents"
    parameters = [{
      name  = "url"
      value = "https://dev.azure.com/${var.organization_name}/${local.project}/_git/${local.repository}/"
    }]
  }
  credential_details = {
    credential_type      = "ServicePrincipal"
    skip_test_connection = false
    service_principal_credentials = {
      tenant_id                = var.tenant_id
      client_id                = var.client_id
      client_secret_wo         = var.client_secret
      client_secret_wo_version = 1
    }
  }
}

resource "fabric_workspace_git" "dev" {
  workspace_id            = fabric_workspace.sales["Dev"].id
  initialization_strategy = "PreferRemote"
  git_provider_details = {
    git_provider_type = "AzureDevOps"
    organization_name = var.organization_name
    project_name      = local.project
    repository_name   = local.repository
    branch_name       = "dev"
    directory_name    = "/items"
  }
  git_credentials = {
    source        = "ConfiguredConnection"
    connection_id = fabric_connection.azure_devops.id
  }

  lifecycle {
    postcondition {
      condition     = self.git_connection_state == "ConnectedAndInitialized"
      error_message = "Dev isn't connected to Git."
    }
  }
}
