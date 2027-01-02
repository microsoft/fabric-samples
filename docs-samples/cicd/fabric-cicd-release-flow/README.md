# Release a Fabric solution from Git with Terraform and fabric-cicd

Sample code for the Microsoft Learn tutorial [Release a Fabric solution from Git with Terraform and fabric-cicd](https://learn.microsoft.com/fabric/cicd/tutorial-release-fabric-solution).

Copy the contents of this folder to the root of an Azure DevOps repository, then follow the tutorial.

| Folder | Contents |
|---|---|
| `items/` | The Fabric items that Git integration syncs with the Dev workspace |
| `templates/` | The semantic model and report, before they're connected to the Dev lakehouse |
| `setup/` | A one-time script that connects the model to the Dev lakehouse |
| `infra/` | Terraform configuration and its Azure pipeline |
| `release/` | fabric-cicd deployment, checks, and the release pipeline |
| `day-100/` | Finished value sets and deployment plan, to compare with your own |

Bulk publish in fabric-cicd is experimental, and deployment plans in Fabric are in preview.
