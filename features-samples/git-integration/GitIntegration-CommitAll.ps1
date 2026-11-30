# This sample script calls the Fabric API to programmatically commit all changes from workspace to Git.

# For documentation, please see:
# https://learn.microsoft.com/en-us/rest/api/fabric/core/git/get-status
# https://learn.microsoft.com/en-us/rest/api/fabric/core/git/commit-to-git

# Instructions:
# 1. Install PowerShell (https://learn.microsoft.com/en-us/powershell/scripting/install/installing-powershell)
# 2. Install Azure PowerShell Az module (https://learn.microsoft.com/en-us/powershell/azure/install-azure-powershell)
# 3. Run PowerShell as an administrator
# 4. Fill in the parameters below
# 5. Change PowerShell directory to where this script is saved
# 6. > ./GitIntegration-CommitAll.ps1
# 7. The script waits for the commit to complete and reports the result

# Parameters - fill these in before running the script!
# =====================================================

$workspaceName = "<WORKSPACE NAME>"      # The name of the workspace
$commitMessage = "<COMMIT MESSAGE>"      # The commit message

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
    $gitStatusResponse = Invoke-RestMethod -Headers $global:fabricHeaders -Uri $gitStatusUrl -Method GET

    if (!$gitStatusResponse) {
        throw "Get Status didn't return a result. Try again later."
    }

    return $gitStatusResponse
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
	
    # Get Status
    $gitStatusResponse = GetGitStatus $workspace.Id

    # Stop if there's nothing to commit
    $workspaceChanges = @($gitStatusResponse.Changes | Where-Object { $_.WorkspaceChange -and $_.WorkspaceChange -ne "None" })
    if ($workspaceChanges.Count -eq 0) {
        Write-Host "Nothing to commit. The workspace '$workspaceName' has no uncommitted changes." -ForegroundColor Yellow
        return
    }

    # Stop if the Git branch is ahead of the workspace
    if (StopIfGitIsAhead $gitStatusResponse) {
        return
    }

    # Commit to Git
    Write-Host "Committing all changes ($($workspaceChanges.Count) items) from workspace '$workspaceName' to Git."

    $commitToGitBody = @{
        mode = "All"
        workspaceHead = $gitStatusResponse.WorkspaceHead
        comment = $commitMessage
    } | ConvertTo-Json

    CommitAndWait $workspace.Id $commitToGitBody

} catch {
    $errorResponse = GetErrorResponse($_.Exception)
    Write-Host "Failed to commit changes from workspace '$workspaceName' to Git. Error response: $errorResponse" -ForegroundColor Red
}