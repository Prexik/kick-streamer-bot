# Updating Kickbot

Kickbot keeps application code in the Git checkout and persistent user data in `KICKBOT_DATA_DIR`. A normal update changes tracked source files; it must not delete or replace the data directory.

Before each update:

1. Stop Kickbot so the database is not being written while you back it up.
2. Back up the entire data directory, including the database, configuration, tokens, and uploaded files.
3. Check that you have not edited tracked application files. The updater should refuse a dirty working tree instead of overwriting local edits.
4. Fetch and apply a fast-forward update only (`git pull --ff-only`). Do not use `git reset --hard` or `git clean` as a routine update command.
5. Install updated Python dependencies, then start Kickbot and check its service log.

## Linux / Debian / Ubuntu

Adjust the paths and systemd service name to match your installation. `DATA_DIR` must point to the same directory configured for the service; if you set `KICKBOT_DATA_DIR` only in `.env` or the systemd unit, set it in this shell too before running the backup. Run these commands after stopping the service:

```sh
APP_DIR=/opt/kickbot
DATA_DIR="${KICKBOT_DATA_DIR:-$HOME/.local/share/kickbot}"
BACKUP_DIR="$HOME/kickbot-backups"
STAMP="$(date +%Y-%m-%d-%H%M%S)"

mkdir -p "$BACKUP_DIR"
tar -C "$DATA_DIR" -czf "$BACKUP_DIR/kickbot-data-$STAMP.tar.gz" .

cd "$APP_DIR"
git status --short
git pull --ff-only
.venv/bin/python -m pip install -r requirements.txt
sudo systemctl restart kickbot.service
sudo systemctl --no-pager --full status kickbot.service
```

If `git status --short` shows local code changes, inspect and save them before updating. Do not discard them blindly.

## Windows

Stop the running Kickbot process first. In PowerShell, from the checkout, set `$DataDir` to the same path configured for the running app, then back up data and fast-forward the source:

```powershell
$AppDir = (Get-Location).Path
$DataDir = if ($env:KICKBOT_DATA_DIR) { $env:KICKBOT_DATA_DIR } else { Join-Path $env:LOCALAPPDATA 'Kickbot' }
$BackupDir = Join-Path $env:USERPROFILE 'kickbot-backups'
$Stamp = Get-Date -Format 'yyyy-MM-dd-HHmmss'

New-Item -ItemType Directory -Force -Path $BackupDir | Out-Null
Compress-Archive -Path (Join-Path $DataDir '*') -DestinationPath (Join-Path $BackupDir "kickbot-data-$Stamp.zip")

git status --short
git pull --ff-only
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Start Kickbot again using the same method you used during installation and check its console or service log.

## Recovery

If an update fails, stop Kickbot. Preserve the failed checkout and logs for diagnosis. Restore the matching data backup only if a database migration or application change damaged the data. A code rollback must use a reviewed Git release/version; do not run `git reset --hard` on a checkout containing local changes.
