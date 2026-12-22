# Writes Keycloak's group membership into the ConfigMap trino-groups (file group provider format).
# Re-run after adding/removing a user or changing their group. Trino re-reads the file within ~1-2 minutes
# (kubelet ConfigMap refresh + file.refresh-period=5s); no restart needed. UNTESTED until you run it.
$ErrorActionPreference = 'Stop'
. "$PSScriptRoot\lib-keycloak.ps1"
$h = Get-KcHeaders
$groups = Invoke-RestMethod -Headers $h -Uri "$script:KcBase/admin/realms/lakehouse/groups"
# Pipeline (not foreach): Windows PowerShell 5.1 can return the JSON array as ONE object; the pipeline always splits it.
$lines = $groups | ForEach-Object {
  $gid = $_.id; $gname = $_.name
  $members = Invoke-RestMethod -Headers $h -Uri "$script:KcBase/admin/realms/lakehouse/groups/$gid/members?max=1000"
  $names = @($members | ForEach-Object { $_.username })
  "${gname}:$($names -join ',')"          # file group provider format  group:user1,user2
}
if (-not $lines) { throw 'No groups returned from Keycloak.' }
$file = "$PSScriptRoot\.local\group.txt"
[IO.File]::WriteAllText($file, (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
Get-Content $file
kubectl create configmap trino-groups -n serving --from-file="group.txt=$file" --dry-run=client -o yaml | kubectl apply -f -
