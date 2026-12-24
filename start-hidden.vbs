' Starts the WhatsApp read-only bridge, with no window.
' A shortcut to this file sits in the Startup folder (shell:startup).
Function Q(s)
  Q = Chr(34) & s & Chr(34)
End Function

Set sh = CreateObject("WScript.Shell")
dir = "C:\Users\USER\whatsapp-bridge"
py  = "C:\Users\USER\AppData\Local\Programs\Python\Python312\python.exe"
sh.CurrentDirectory = dir

sh.Run "cmd /c " & Q(Q(dir & "\wa-bridge.exe") & " serve >> " & Q(dir & "\data\bridge.log") & " 2>&1"), 0, False

' The transcriber now runs from the scheduled task "WhatsApp Transcriber" (transcribe-once.vbs).
