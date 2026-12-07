# This sample script calls the Fabric API to programmatically commit selective changes from workspace to Git.

# For documentation, please see:
# https://learn.microsoft.com/rest/api/fabric/core/git/get-status
# https://learn.microsoft.com/rest/api/fabric/core/git/commit-to-git

# Instructions:
# 1. Install PowerShell (https://learn.microsoft.com/powershell/scripting/install/installing-powershell)
# 2. Install Azure PowerShell Az module (https://learn.microsoft.com/powershell/azure/install-azure-powershell)
# 3. Run PowerShell as an administrator
# 4. Fill in the parameters below
# 5. Change PowerShell directory to where this script is saved
# 6. > ./GitIntegration-CommitSelective.ps1
# 7. The script waits for the commit to complete and reports the result

# Parameters - fill these in before running the script!
# =====================================================

$workspaceName = "<WORKSPACE NAME>"       # The name of the workspace

$commitMessage = "<COMMIT MESSAGE>"       # The commit message

$datasetsNames = @("<SEMANTIC MODEL NAME>") # The names of the semantic models (datasets) to be committed

$reportsNames = @("<REPORT NAME>")        # The name of the reports to be committed

$principalType = "<PRINCIPAL TYPE>" # Choose either "UserPrincipal" or "ServicePrincipal"

# Relevant for ServicePrincipal
$clientId = "<CLIENT ID>"                   #The application (client) ID of the service principal
$tenantId = "<TENANT ID>"                   #The directory (tenant) ID of the service principal
$servicePrincipalSecret = "<SECRET VALUE>"  #The secret value of the service principal

# End Parameters =======================================

$global:baseUrl = "<Base URL>" # Replace with environment-specific base URL. For example: "https://api.fabric.microsoft.com/v1"

$global:resourceUrl = "https://api.fabric.microsoft.com"

$global:fabricHeaders = @{}

function SetFabricHeaders() {
    if ($principalType -eq "UserPrincipal") {
        $secureFabricToken = GetSecureTokenForUserPrincipal
    } elseif ($principalType -eq "ServicePrincipal") {
        $secureFabricToken = GetSecureTokenForServicePrincipal

    } else {
        throw "Invalid principal type. Please choose either 'UserPrincipal' or 'ServicePrincipal'."
    }

    # Convert SecureString to plain text
    $fabricToken = ConvertSecureStringToPlainText($secureFabricToken)

    $global:fabricHeaders = @{
        'Content-Type' = "application/json"
        'Authorization' = "Bearer $fabricToken"
    }
}

function GetSecureTokenForUserPrincipal() {
    #Login to Azure interactively
    Connect-AzAccount | Out-Null

    # Get authentication
    $secureFabricToken = (Get-AzAccessToken -AsSecureString -ResourceUrl $global:resourceUrl).Token

    return $secureFabricToken
}

function GetSecureTokenForServicePrincipal() {
    $secureServicePrincipalSecret  = ConvertTo-SecureString -String $servicePrincipalSecret -AsPlainText -Force
    $credential = New-Object -TypeName System.Management.Automation.PSCredential -ArgumentList $clientId, $secureServicePrincipalSecret

    #Login to Azure using service principal
    Connect-AzAccount -ServicePrincipal -TenantId $tenantId -Credential $credential | Out-Null

    # Get authentication
    $secureFabricToken = (Get-AzAccessToken -AsSecureString -ResourceUrl $global:resourceUrl).Token
    
    return $secureFabricToken
}

function ConvertSecureStringToPlainText($secureString) {
    $ssPtr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureString)
    try {
        $plainText = [System.Runtime.InteropServices.Marshal]::PtrToStringBSTR($ssPtr)
    } finally {
        [System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ssPtr)
    }
    return $plainText
}

function GetWorkspaceByName($workspaceName) {
    # Get workspaces    
    $getWorkspacesUrl = "$global:baseUrl/workspaces"
    $workspaces = (Invoke-RestMethod -Headers $global:fabricHeaders -Uri $getWorkspacesUrl -Method GET).value

    # Try to find the workspace by display name
    $workspace = $workspaces | Where-Object {$_.DisplayName -eq $workspaceName}

    return $workspace
}

function GetErrorResponse($exception) {
    # Relevant only for PowerShell Core
    $errorResponse = $_.ErrorDetails.Message
 
    if(!$errorResponse) {
        # This is needed to support Windows PowerShell
        if (!$exception.Response) {
            return $exception.Message
        }
        $result = $exception.Response.GetResponseStream()
        $reader = New-Object System.IO.StreamReader($result)
        $reader.BaseStream.Position = 0
        $reader.DiscardBufferedData()
        $errorResponse = $reader.ReadToEnd();
    }
 
    return $errorResponse
}

function WaitForOperation($operationId, $retryAfter) {
    # Poll the long running operation until it completes
    $getOperationStateUrl = "$global:baseUrl/operations/$operationId"
    $sleepSeconds = 5
    if ($retryAfter) { $sleepSeconds = [int]"$retryAfter" }

    do {
        $operationState = Invoke-RestMethod -Headers $global:fabricHeaders -Uri $getOperationStateUrl -Method GET
        Write-Host "Long running operation status: $($operationState.Status)"
        if ($operationState.Status -in @("NotStarted", "Running")) {
            Start-Sleep -Seconds $sleepSeconds
        }
    } while ($operationState.Status -in @("NotStarted", "Running"))

    return $operationState
}

function GetGitStatus($workspaceId) {
    $gitStatusUrl = "$global:baseUrl/workspaces/$workspaceId/git/status"
    $gitStatusResponse = Invoke-WebRequest -Headers $global:fabricHeaders -Uri $gitStatusUrl -Method GET

    # Get Status returns 200 OK with the result, or 202 Accepted with an empty body while it runs as a long running operation
    if ($gitStatusResponse.StatusCode -eq 202) {
        $operationId = $gitStatusResponse.Headers['x-ms-operation-id']
        $retryAfter = $gitStatusResponse.Headers['Retry-After']
        Write-Host "Get Status is running as long running operation '$operationId'. Waiting for it to complete."

        $operationState = WaitForOperation $operationId $retryAfter
        if ($operationState.Status -ne "Succeeded") {
            throw "Get Status failed. Error response: $($operationState.Error | ConvertTo-Json)"
        }

        $getOperationResultUrl = "$global:baseUrl/operations/$operationId/result"
        $gitStatus = Invoke-RestMethod -Headers $global:fabricHeaders -Uri $getOperationResultUrl -Method GET
    } else {
        $gitStatus = $gitStatusResponse.Content | ConvertFrom-Json
    }

    if (!$gitStatus) {
        throw "Get Status didn't return a result. Try again later."
    }

    return $gitStatus
}

function StopIfGitIsAhead($gitStatusResponse) {
    # Commit is blocked while the Git branch has commits that aren't in the workspace yet
    if ($gitStatusResponse.WorkspaceHead -eq $gitStatusResponse.RemoteCommitHash) {
        return $false
    }

    Write-Host "Can't commit: the Git branch has commits that aren't in the workspace yet (workspace head: '$($gitStatusResponse.WorkspaceHead)', remote commit: '$($gitStatusResponse.RemoteCommitHash)'). Update the workspace from Git first (see GitIntegration-UpdateFromGit.ps1), then run this script again." -ForegroundColor Red

    $conflicts = @($gitStatusResponse.Changes | Where-Object { $_.ConflictType -eq "Conflict" })
    if ($conflicts.Count -gt 0) {
        Write-Host "Items changed in both the workspace and Git (resolve them during the update):" -ForegroundColor Red
        $conflicts | ForEach-Object { Write-Host " - $($_.ItemMetadata.DisplayName) ($($_.ItemMetadata.ItemType))" -ForegroundColor Red }
    }

    return $true
}

function CommitAndWait($workspaceId, $commitToGitBody) {
    $commitToGitUrl = "$global:baseUrl/workspaces/$workspaceId/git/commitToGit"
    $commitToGitResponse = Invoke-WebRequest -Headers $global:fabricHeaders -Uri $commitToGitUrl -Method POST -Body $commitToGitBody

    # 200 OK means the commit already completed; only 202 Accepted returns a long running operation to poll
    if ($commitToGitResponse.StatusCode -eq 200) {
        Write-Host "Commit completed successfully." -ForegroundColor Green
        return
    }

    $operationId = $commitToGitResponse.Headers['x-ms-operation-id']
    $retryAfter = $commitToGitResponse.Headers['Retry-After']
    Write-Host "Long Running Operation ID: '$operationId' has been scheduled with a retry-after time of '$retryAfter' seconds."

    $operationState = WaitForOperation $operationId $retryAfter
    if ($operationState.Status -eq "Failed") {
        Write-Host "Commit failed. Error response: $($operationState.Error | ConvertTo-Json)" -ForegroundColor Red
    } else {
        Write-Host "Commit completed successfully." -ForegroundColor Green
    }
}

try {
    SetFabricHeaders

    $workspace = GetWorkspaceByName $workspaceName 
    
    # Verify the existence of the requested workspace
	if(!$workspace) {
	  Write-Host "A workspace with the requested name was not found." -ForegroundColor Red
	  return
	}

    # Check for duplicates in the request items
    if (($datasetsNames | Group-Object | Where-Object { $_.Count -gt 1 }).Count -gt 0) {
        Write-Host "Duplicate items found in datasetsNames." -ForegroundColor Red
        return
    }

    if (($reportsNames | Group-Object | Where-Object { $_.Count -gt 1 }).Count -gt 0) {
        Write-Host "Duplicate items found in reportsNames." -ForegroundColor Red
        return
    }

    # Get Status
    $gitStatusResponse = GetGitStatus $workspace.Id

    # Keep only the requested items that have changes in the workspace
    # Semantic models can be reported with item type "dataset" or "SemanticModel"
    $selectedChanges = @($gitStatusResponse.Changes | Where-Object {
        ($_.WorkspaceChange -and $_.WorkspaceChange -ne "None") -and (
            ($datasetsNames -contains $_.ItemMetadata.DisplayName -and $_.ItemMetadata.ItemType -in @("dataset", "SemanticModel")) -or
            ($reportsNames -contains $_.ItemMetadata.DisplayName -and $_.ItemMetadata.ItemType -eq "Report"))
    })

    # Stop if there's nothing to commit
    if ($selectedChanges.Count -eq 0) {
        Write-Host "Nothing to commit. None of the requested items has uncommitted changes in workspace '$workspaceName'." -ForegroundColor Yellow
        return
    }

    # Stop if the Git branch is ahead of the workspace
    if (StopIfGitIsAhead $gitStatusResponse) {
        return
    }

    # Commit to Git
    Write-Host "Committing $($selectedChanges.Count) selected items from workspace '$workspaceName' to Git."

    $commitToGitBody = @{
        mode = "Selective"
        workspaceHead = $gitStatusResponse.WorkspaceHead
        items = @($selectedChanges | ForEach-Object {@{
                objectId = $_.ItemMetadata.ItemIdentifier.ObjectId
                logicalId = $_.ItemMetadata.ItemIdentifier.LogicalId
            }
        })
        comment = $commitMessage
    } | ConvertTo-Json -Depth 4

    CommitAndWait $workspace.Id $commitToGitBody

} catch {
    $errorResponse = GetErrorResponse($_.Exception)
    Write-Host "Failed to commit changes from workspace '$workspaceName' to Git. Error response: $errorResponse" -ForegroundColor Red
}