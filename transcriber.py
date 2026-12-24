"""Background transcription of WhatsApp voice notes (Hebrew, local, CPU).

Reads untranscribed voice notes from messages.db (newest first, back to 7 days),
asks the running bridge to fetch missing files (/download on 127.0.0.1:8377),
decodes them with ffmpeg and transcribes with ivrit-ai Whisper.

    python transcriber.py            run forever
    python transcriber.py --once N   transcribe N notes and exit (for testing)
"""
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("WA_DATA") or os.path.join(HERE, "data")
DB = os.path.join(DATA, "messages.db")
MODEL = "ivrit-ai/whisper-large-v3-turbo-ct2"
BACKFILL_DAYS = 7
MAX_FAILS = 3
POLL_SECONDS = 5
NO_WINDOW = 0x08000000 if os.name == "nt" else 0

_lock_socket = None  # kept global so it is never garbage-collected


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def single_instance():
    global _lock_socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 8378))
    except OSError:
        log("another transcriber is already running - exiting")
        sys.exit(0)
    _lock_socket = s


def low_priority():
    try:
        if os.name == "nt":
            import ctypes
            BELOW_NORMAL = 0x00004000
            ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(), BELOW_NORMAL)
        else:
            os.nice(10)
    except Exception as e:  # not fatal
        log("could not lower priority:", e)


def ffmpeg_path():
    p = shutil.which("ffmpeg")
    if p:
        return p
    for c in (
        os.path.expandvars(r"%LOCALAPPDATA%\Microsoft\WinGet\Links\ffmpeg.exe"),
        "/opt/homebrew/bin/ffmpeg",
        "/usr/local/bin/ffmpeg",
    ):
        if os.path.exists(c):
            return c
    raise SystemExit("ffmpeg not found")


def physical_cores():
    n = os.cpu_count() or 2
    return max(1, n // 2)


def connect():
    con = sqlite3.connect(DB, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    return con


def next_note(con):
    since = int(time.time()) - BACKFILL_DAYS * 86400
    return con.execute(
        """SELECT chat_jid, id, media_file, coalesce(transcript_status,'') FROM messages
           WHERE kind IN ('voice','audio') AND transcript IS NULL
             AND coalesce(transcript_status,'') NOT LIKE 'gave_up%' AND ts >= ?
           ORDER BY (transcript_status IS NOT NULL), ts DESC LIMIT 1""",
        (since,),
    ).fetchone()


def fetch_file(chat, mid):
    q = urllib.parse.urlencode({"chat": chat, "id": mid})
    req = urllib.request.Request("http://127.0.0.1:8377/download?" + q, headers={"Host": "127.0.0.1:8377"})
    try:
        with urllib.request.urlopen(req, timeout=240) as r:
            return json.load(r)["path"]
    except urllib.error.HTTPError as e:
        raise RuntimeError(json.load(e).get("error", str(e)))


def decode(ffmpeg, path):
    import numpy as np
    out = subprocess.run(
        [ffmpeg, "-nostdin", "-v", "error", "-i", path, "-f", "s16le", "-ac", "1", "-ar", "16000", "-"],
        capture_output=True, check=True, creationflags=NO_WINDOW,
    ).stdout
    return np.frombuffer(out, np.int16).astype(np.float32) / 32768.0


def mark_fail(con, chat, mid, status, err):
    n = int(status.split(":")[1]) + 1 if status.startswith("fail:") else 1
    new = "gave_up" if n >= MAX_FAILS else f"fail:{n}"
    con.execute("UPDATE messages SET transcript_status=? WHERE chat_jid=? AND id=?", (new, chat, mid))
    con.commit()
    log(f"failed #{mid} ({new}): {err}")


def main():
    once = None
    if "--once" in sys.argv:
        i = sys.argv.index("--once")
        once = int(sys.argv[i + 1]) if i + 1 < len(sys.argv) else 1
    single_instance()
    low_priority()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    ffmpeg = ffmpeg_path()
    os.environ.setdefault("HF_HUB_DISABLE_TELEMETRY", "1")

    log(f"loading model {MODEL} (first run downloads ~1.5GB)...")
    from faster_whisper import WhisperModel
    model = WhisperModel(MODEL, device="cpu", compute_type="int8", cpu_threads=physical_cores())
    log("model ready")

    con = connect()
    done = 0
    while True:
        row = next_note(con)
        if not row:
            if once is not None:
                log("nothing left to transcribe")
                return
            time.sleep(POLL_SECONDS)
            continue
        chat, mid, path, status = row
        try:
            if not path or not os.path.exists(path):
                path = fetch_file(chat, mid)
            audio = decode(ffmpeg, path)
            t0 = time.time()
            segments, _ = model.transcribe(
                audio, language="he", vad_filter=True, beam_size=1, condition_on_previous_text=False
            )
            text = " ".join(s.text.strip() for s in segments).strip()
            con.execute(
                "UPDATE messages SET transcript=?, transcript_status='done' WHERE chat_jid=? AND id=?",
                (text, chat, mid),
            )
            con.commit()
            log(f"transcribed #{mid}: {len(audio) / 16000:.0f}s audio in {time.time() - t0:.0f}s")
            done += 1
        except Exception as e:
            mark_fail(con, chat, mid, status, e)
        if once is not None and done >= once:
            return


if __name__ == "__main__":
    main()
