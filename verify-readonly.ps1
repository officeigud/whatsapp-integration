# verify-readonly.ps1 - fails (exit 1) unless the bridge code is strictly read-only.
# Run before every build:  powershell -ExecutionPolicy Bypass -File verify-readonly.ps1
$ErrorActionPreference = 'Stop'
$dir = Split-Path -Parent $MyInvocation.MyCommand.Path
$fail = @()

# Allow-list of whatsmeow client calls (anything else fails).
$allowed = @(
  'AddEventHandler','Connect','Disconnect','GetQRChannel','IsLoggedIn','ParseWebMessage',
  'Download','GetJoinedGroups','Store.Contacts.GetContact','Store.Contacts.GetAllContacts',
  'Store.LIDs.GetPNForLID'
)
# Forbidden anywhere, in any form (also in comments and strings).
$forbidden = @(
  'DangerousInternals','SendMessage','SendPeerMessage','MarkRead','SendPresence','SendChatPresence',
  'SubscribePresence','RevokeMessage','BuildRevoke','BuildReaction','BuildEdit','Upload',
  'SetPrivacySetting','SetGroup','UpdateGroupParticipants','UpdateBlocklist','RejectCall','Logout'
)

$goFiles = Get-ChildItem -Path $dir -Filter *.go -File
if (-not $goFiles) { $fail += 'no .go files found' }
foreach ($f in $goFiles) {
  $code = [IO.File]::ReadAllText($f.FullName)
  foreach ($m in [regex]::Matches($code, '(?<![A-Za-z0-9_])cli\.([A-Za-z0-9_.]+)\s*\(')) {
    $name = $m.Groups[1].Value
    if ($allowed -notcontains $name) { $fail += "$($f.Name): call not on allow-list: cli.$name(" }
  }
  foreach ($w in $forbidden) {
    if ($code -match [regex]::Escape($w)) { $fail += "$($f.Name): forbidden name: $w" }
  }
  # The client may live only in the variable `cli` - no aliases that dodge the check.
  $decl = [regex]::Matches($code, '\*whatsmeow\.Client\b').Count
  if ($decl -gt 1) { $fail += "$($f.Name): *whatsmeow.Client referenced $decl times (only the cli declaration is allowed)" }
  if ($code -match '(?<![A-Za-z0-9_])[A-Za-z_][A-Za-z0-9_]*\s*:?=\s*cli\s*($|[;\r\n),])') { $fail += "$($f.Name): cli is copied to another variable" }
}

# The chat connector may only run read commands and must not touch the network.
$mcp = Join-Path $dir 'whatsapp_mcp.py'
if (Test-Path $mcp) {
  $py = [IO.File]::ReadAllText($mcp)
  # Whole words, so the protocol's required "serverInfo" key is not a false hit.
  foreach ($w in @('\bdownload', '\bserve\b', 'urllib', 'http\.client', '\brequests\b', '\bsocket')) {
    if ($py -match $w) { $fail += "whatsapp_mcp.py: forbidden word: $w" }
  }
  foreach ($m in [regex]::Matches($py, 'run_bridge\(\s*"([A-Za-z_-]+)"')) {
    if (@('status','chats','read','search') -notcontains $m.Groups[1].Value) { $fail += "whatsapp_mcp.py: command not allowed: $($m.Groups[1].Value)" }
  }
  if ([regex]::Matches($py, 'subprocess\.(run|Popen|call|check_output|check_call)').Count -ne 1) { $fail += 'whatsapp_mcp.py: exactly one subprocess call (inside run_bridge) is allowed' }
  if ($py -match '\bos\.(system|popen|exec)') { $fail += 'whatsapp_mcp.py: os.system/popen/exec not allowed' }
  if ($py -notmatch 'ALLOWED\s*=\s*\(\s*"status",\s*"chats",\s*"read",\s*"search"\s*\)') { $fail += 'whatsapp_mcp.py: ALLOWED command tuple missing or changed' }
}

if ($fail.Count) {
  Write-Host 'READ-ONLY CHECK FAILED:' -ForegroundColor Red
  $fail | ForEach-Object { Write-Host "  - $_" }
  exit 1
}
Write-Host "READ-ONLY CHECK PASSED ($($goFiles.Count) Go file(s)$(if (Test-Path $mcp) { ', whatsapp_mcp.py' }))" -ForegroundColor Green
exit 0
