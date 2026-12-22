# Post-import fix-ups for realm 'lakehouse' (idempotent). Normal PowerShell, repo root:
#   .\platform\keycloak-postimport.ps1
# Needs Keycloak up, forward.ps1 running, CA trusted, and platform\.local\credentials.txt.
# UNTESTED until you run it.
$ErrorActionPreference = 'Stop'
$base = 'https://keycloak.lakehouse.localtest.me:8443'
$credFile = "$PSScriptRoot\.local\credentials.txt"
$pw = (Select-String -Path $credFile -Pattern 'kcadmin / (\S+)').Matches[0].Groups[1].Value

$tok = (Invoke-RestMethod -Method Post -Uri "$base/realms/master/protocol/openid-connect/token" `
  -Body @{ grant_type = 'password'; client_id = 'admin-cli'; username = 'kcadmin'; password = $pw }).access_token
$h = @{ Authorization = "Bearer $tok" }

# Fix: the built-in account-console client is created without web origins on import,
# so its token request is rejected with {"error":"Invalid origin"}.
$c = @(Invoke-RestMethod -Headers $h -Uri "$base/admin/realms/lakehouse/clients?clientId=account-console")[0]
Write-Host "account-console BEFORE: webOrigins=[$($c.webOrigins -join ',')] rootUrl=$($c.rootUrl) redirectUris=[$($c.redirectUris -join ',')]"
if (@($c.webOrigins) -notcontains '+') {
  $c | Add-Member -NotePropertyName webOrigins -NotePropertyValue @('+') -Force
  Invoke-RestMethod -Method Put -Headers $h -ContentType 'application/json' `
    -Uri "$base/admin/realms/lakehouse/clients/$($c.id)" -Body ($c | ConvertTo-Json -Depth 10) | Out-Null
  Write-Host "account-console AFTER: webOrigins=[+]"
} else { Write-Host 'already set, nothing to do' }
