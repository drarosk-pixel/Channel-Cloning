"""Install the owner-only Telegram worker on a Linux VPS running systemd."""
import argparse
import fcntl
import getpass
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time


UNIT = "quiz-cloning-owner.service"
APP = Path("/opt/quiz-cloning-owner")
CONFIG = Path("/etc/quiz-cloning-owner/worker.env")
UNIT_PATH = Path("/etc/systemd/system") / UNIT
FILES = ("bot.py", "group_clone.py", "FastTelethon.py", "requirements.txt")


def ask_secret(prompt, pattern):
    while True:
        value = getpass.getpass(prompt)
        if re.fullmatch(pattern, value):
            return value
        print("Please check the value and enter it again.")


def write_config(args):
    if CONFIG.exists() and not args.configure:
        return
    if not sys.stdin.isatty():
        raise SystemExit("Run this installer in an interactive VPS terminal for first-time setup.")
    api_hash = ask_secret("Telegram API hash (hidden): ", r"[0-9a-fA-F]{32}")
    token = ask_secret("Telegram bot token (hidden): ", r"[0-9]+:[A-Za-z0-9_-]+")
    password = getpass.getpass("Telegram two-step password (hidden, Enter if disabled): ")
    values = {
        "GROUP_API_ID": args.api_id, "GROUP_OWNER_ID": args.owner_id,
        "GROUP_API_HASH": api_hash, "GROUP_BOT_TOKEN": token, "GROUP_OWNER_2FA": password,
    }
    CONFIG.parent.mkdir(mode=0o700, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=CONFIG.parent, delete=False) as f:
        for name, value in values.items():
            escaped = value.replace("\\", "\\\\").replace('"', '\\"')
            print(f'{name}="{escaped}"', file=f)
    os.replace(f.name, CONFIG)


def run(*cmd, **kwargs):
    return subprocess.run(cmd, check=True, **kwargs)


def install():
    if sys.version_info < (3, 10) or os.geteuid() != 0 or not Path("/run/systemd/system").is_dir():
        raise SystemExit("Run with sudo and Python 3.10+ on a Linux VPS running systemd.")
    os.umask(0o022)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("api_id")
    parser.add_argument("owner_id")
    parser.add_argument("--configure", action="store_true", help="replace the saved credentials")
    args = parser.parse_args()
    if not all(re.fullmatch(r"[1-9][0-9]*", value) for value in (args.api_id, args.owner_id)):
        parser.error("api_id and owner_id must be positive integers")

    source = Path(__file__).resolve().parent
    unit = (source / UNIT).read_bytes()
    if UNIT_PATH.exists() and UNIT_PATH.read_bytes() != unit:
        raise SystemExit(f"A different service already uses {UNIT_PATH}.")
    APP.mkdir(mode=0o755, exist_ok=True)
    lock = (APP / ".install.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    write_config(args)
    signature = hashlib.sha256(sys.version.encode())
    for name in FILES:
        signature.update((source / name).read_bytes())
    release = APP / ("release-" + signature.hexdigest()[:24])
    ready = release / ".installed"
    if not ready.exists():
        if release.exists():
            shutil.rmtree(release)
        release.mkdir(mode=0o755)
        try:
            for name in FILES:
                shutil.copyfile(source / name, release / name)
            run(sys.executable, "-m", "venv", str(release / "venv"))
            python = release / "venv/bin/python"
            run(python, "-m", "pip", "install", "--disable-pip-version-check", "-r", release / "requirements.txt")
            run(python, "-c", "import telethon, qrcode, cryptg, hachoir, PIL, group_clone, FastTelethon", cwd=release)
            ready.touch()
        except BaseException:
            shutil.rmtree(release)
            raise
    with tempfile.TemporaryDirectory(dir=APP) as staging:
        link = Path(staging) / "current"
        link.symlink_to(release)
        os.replace(link, APP / "current")
    with tempfile.NamedTemporaryFile(dir=UNIT_PATH.parent, delete=False) as f:
        f.write(unit)
        os.fchmod(f.fileno(), 0o644)
    os.replace(f.name, UNIT_PATH)
    run("systemctl", "daemon-reload")
    run("systemctl", "enable", UNIT)
    run("systemctl", "restart", UNIT)
    invocation = run("systemctl", "show", "--value", "-p", "InvocationID", UNIT,
                     capture_output=True, text=True).stdout.strip()
    for _ in range(30):
        logs = run("journalctl", "--no-pager", "-o", "cat", "-n", "80", "_SYSTEMD_INVOCATION_ID=" + invocation,
                   capture_output=True, text=True).stdout
        if "Now listening for messages." in logs and subprocess.run(
                ["systemctl", "is-active", "--quiet", UNIT]).returncode == 0:
            print("Telegram connected. Open the bot and send /ping, then /login.")
            return
        if "ERROR: could not start" in logs:
            break
        time.sleep(2)
    raise SystemExit(f"Telegram startup is unverified. Check: journalctl -u {UNIT} -n 50")


if __name__ == "__main__":
    install()
