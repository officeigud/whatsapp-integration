' Transcribes the waiting voice notes once, with no window, then exits.
' Started by the scheduled task "WhatsApp Transcriber" every 2 hours, 07:00-17:00.
Function Q(s)
  Q = Chr(34) & s & Chr(34)
End Function

' A missed run may start late: never start outside 07:00-19:00.
If Hour(Now) < 7 Or Hour(Now) >= 19 Then WScript.Quit 0

Set sh = CreateObject("WScript.Shell")
dir = "C:\Users\USER\whatsapp-bridge"
py  = "C:\Users\USER\AppData\Local\Programs\Python\Python312\python.exe"
sh.CurrentDirectory = dir
WScript.Quit sh.Run("cmd /c " & Q(Q(py) & " -I " & Q(dir & "\transcriber.py") & " --once 100000 >> " & Q(dir & "\data\transcriber.log") & " 2>&1"), 0, True)