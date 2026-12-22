#!/usr/bin/env python3
"""
check_leaks.py - Pre-push Security & Credential Leak Auditor.
GitHub par commit/push karne se pehle scan karta hai ki kahin
private API keys, BOT_TOKEN, API_HASH, ya .env expose toh nahi ho raha.
"""

import os
import re
import sys
from pathlib import Path

TELEGRAM_BOT_TOKEN_REGEX = re.compile(r"\b\d{8,11}:[a-zA-Z0-9_-]{35}\b")
API_HASH_REGEX = re.compile(r"\bAPI_HASH\s*=\s*['\"]?[a-fA-F0-9]{32}['\"]?")
HOST_SECRET_REGEX = re.compile(
    r"\b(?:STREAMTAPE_LOGIN|STREAMTAPE_KEY|LPLAYGO_KEY|STREAMFILE_KEY|SESSION_STRING|USER_SESSION_STRING)"
    r"\s*=\s*['\"]?(?!your_)[A-Za-z0-9_=-]{12,}['\"]?(?=\s*(?:#|$))"
)
PRIVATE_KEY_REGEX = re.compile(r"-----BEGIN\s+(?:RSA|OPENSSH|DSA|EC|PGP)?\s*PRIVATE\s+KEY-----")

IGNORED_DIRS = {".git", ".venv", ".pytest_cache", "__pycache__", ".idea", ".vscode", "temp", "downloads", "venv"}
IGNORED_FILES = {
    ".env",
    "sent_posts.json",
    "sent_fingerprints.json",
    "watchlist_fingerprints.json",
    "user_settings.json",
    "bot_state.json",
    "cookies.txt",
    "ButcherScraper_Colab.ipynb",
}
ALLOWED_EXTENSIONS = {".py", ".md", ".txt", ".json", ".ipynb", ".yml", ".yaml", ".example"}


def run_security_check() -> bool:
    root = Path(__file__).resolve().parent
    print("=" * 65)
    print("RUNNING PRE-PUSH SECURITY & CREDENTIAL LEAK CHECK")
    print("=" * 65)

    has_error = False

    # 1. Check .gitignore
    gitignore = root / ".gitignore"
    if not gitignore.exists():
        print("[FAIL] CRITICAL: .gitignore does not exist!")
        has_error = True
    else:
        lines = [line.strip() for line in gitignore.read_text(encoding="utf-8").splitlines()]
        if ".env" not in lines:
            print("[FAIL] CRITICAL: '.env' is NOT present in .gitignore!")
            has_error = True
        else:
            print("[OK] .gitignore properly ignores '.env'")
        if "*.ipynb" not in lines and "ButcherScraper_Colab.ipynb" not in lines:
            print("[FAIL] CRITICAL: Local '.ipynb' notebooks are NOT ignored in .gitignore!")
            has_error = True

    # 2. Check .env.example
    env_example = root / ".env.example"
    if env_example.exists():
        example_text = env_example.read_text(encoding="utf-8")
        if TELEGRAM_BOT_TOKEN_REGEX.findall(example_text) or API_HASH_REGEX.findall(example_text):
            print("[FAIL] CRITICAL: Real credentials found in .env.example!")
            has_error = True
        else:
            print("[OK] .env.example contains only placeholder credentials")
    else:
        print("[WARN] .env.example not found.")

    # 3. Scan committable files
    scanned_count = 0
    leaks = []

    import subprocess
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in IGNORED_DIRS]
        for fname in filenames:
            if fname in IGNORED_FILES:
                continue
            fpath = Path(dirpath) / fname
            if fpath.suffix not in ALLOWED_EXTENSIONS and fname != ".env.example":
                continue
            if fpath.suffix == ".ipynb":
                try:
                    ign = subprocess.run(["git", "check-ignore", "-q", str(fpath)], cwd=root, capture_output=True)
                    if ign.returncode == 0:
                        continue
                except Exception:
                    pass

            scanned_count += 1
            try:
                text = fpath.read_text(encoding="utf-8", errors="ignore")
            except Exception as e:
                print(f"[WARN] Could not read {fpath}: {e}")
                continue

            if TELEGRAM_BOT_TOKEN_REGEX.findall(text):
                leaks.append((fpath.relative_to(root), "Telegram Bot Token"))
            if API_HASH_REGEX.findall(text):
                leaks.append((fpath.relative_to(root), "API_HASH hex credential"))
            if HOST_SECRET_REGEX.search(text):
                leaks.append((fpath.relative_to(root), "Hardcoded host/session API secret"))
            if PRIVATE_KEY_REGEX.search(text):
                leaks.append((fpath.relative_to(root), "Private cryptographic key block"))

    print(f"Scanned {scanned_count} files.")
    if leaks:
        print("\n[FAIL] CRITICAL LEAKS DETECTED:")
        for relpath, reason in leaks:
            print(f"  - {relpath}: {reason}")
        has_error = True
    else:
        print("[OK] No hardcoded tokens, API hashes, or private keys found!")

    print("=" * 65)
    return not has_error


if __name__ == "__main__":
    ok = run_security_check()
    sys.exit(0 if ok else 1)
