# Small helpers for Keycloak's admin API. Dot-source:  . "$PSScriptRoot\lib-keycloak.ps1"
# Needs: forward.ps1 running, local CA trusted, platform\.local\credentials.txt
$script:KcBase = 'https://keycloak.lakehouse.localtest.me:8443'
function Get-KcHeaders {
  $pw = (Select-String -Path "$PSScriptRoot\.local\credentials.txt" -Pattern 'kcadmin / (\S+)').Matches[0].Groups[1].Value
  $tok = (Invoke-RestMethod -Method Post -Uri "$script:KcBase/realms/master/protocol/openid-connect/token" `
    -Body @{ grant_type = 'password'; client_id = 'admin-cli'; username = 'kcadmin'; password = $pw }).access_token
  @{ Authorization = "Bearer $tok" }
}
