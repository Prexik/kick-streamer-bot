# Installation guide

Kickbot currently requires Python 3.11 or newer and Git. Install it on a machine you control. Keep the `.env` file and the data directory private.

## Before you install

Prepare the following:

- A Kick broadcaster account and a separate Kick account for the bot
- A Kick developer application with an OAuth redirect URL that matches the public URL of your Kickbot instance exactly
- A domain name and HTTPS reverse proxy if the site will be reachable from the internet
- The bot account added as a moderator in the broadcaster's channel

Connect the broadcaster account for administration. Connect the dedicated bot account for reading and sending chat messages. Grant only the permissions the app requires. Kick's available scopes can change; use the current requirements shown in Kick's developer portal and the Kickbot connection screen.

## Linux (Debian / Ubuntu)

Run the app as a dedicated unprivileged user. The example uses `/opt/kickbot` for code, `/var/lib/kickbot` for persistent data, and systemd for automatic startup.

### Install dependencies and create the service user

```sh
sudo apt update
sudo apt install -y git python3 python3-venv python3-pip
sudo useradd --system --create-home --home-dir /var/lib/kickbot --shell /usr/sbin/nologin kickbot
sudo install -d -o kickbot -g kickbot /opt/kickbot /var/lib/kickbot
sudo -u kickbot git clone https://github.com/Prexik/kick-streamer-bot.git /opt/kickbot
sudo -u kickbot python3 -m venv /opt/kickbot/.venv
sudo -u kickbot /opt/kickbot/.venv/bin/python -m pip install -r /opt/kickbot/requirements.txt
sudo -u kickbot cp /opt/kickbot/.env.example /opt/kickbot/.env
sudo chmod 600 /opt/kickbot/.env
```


### Configure Kickbot

Edit `/opt/kickbot/.env` and enter your own Kick channel slug, broadcaster and bot user IDs, Kick application credentials, exact OAuth callback URL, and a long random `ADMIN_SESSION_SECRET`. `KICK_CHANNEL_SLUG` controls the live/offline check, channel link, and channel event subscription, so each installation monitors its own channel. `KICK_STREAMER_USERNAME` is optional and is used only as a display name; if empty, Kickbot derives it from the channel slug. `ADMIN_KICK_USER_IDS` is the comma-separated list of administrator Kick IDs for this installation. Set:

```dotenv
KICKBOT_DATA_DIR=/var/lib/kickbot
```

Generate a session secret with:

```sh
python3 -c 'import secrets; print(secrets.token_urlsafe(48))'
```

Then apply ownership and permissions:

```sh
sudo chown kickbot:kickbot /opt/kickbot/.env
sudo chmod 600 /opt/kickbot/.env
```

### Create the systemd service

Create `/etc/systemd/system/kickbot.service`:

```ini
[Unit]
Description=Kickbot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=kickbot
Group=kickbot
WorkingDirectory=/opt/kickbot
EnvironmentFile=/opt/kickbot/.env
Environment=KICKBOT_DATA_DIR=/var/lib/kickbot
ExecStart=/opt/kickbot/.venv/bin/uvicorn main:app --host 127.0.0.1 --port 8000
Restart=on-failure
RestartSec=5
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

Enable and start it:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now kickbot.service
sudo systemctl status kickbot.service --no-pager
sudo journalctl -u kickbot.service -n 100 --no-pager
```

Configure your HTTPS reverse proxy to send requests to `http://127.0.0.1:8000`. Do not expose the app directly on the public network without HTTPS and a reviewed proxy configuration.

## Windows

Use a regular Windows account; do not run the bot as Administrator.

1. Install Git for Windows and Python 3.11 or newer. During Python setup, enable the Python launcher (`py`).
2. Open PowerShell and clone the repository:

```powershell
git clone https://github.com/Prexik/kick-streamer-bot.git
Set-Location .\kick-streamer-bot
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

3. Generate an admin session secret:

```powershell
py -3 -c "import secrets; print(secrets.token_urlsafe(48))"
```

4. Open `.env` in a text editor. Enter your own Kick channel slug, broadcaster and bot Kick user IDs, Kick application credentials, exact OAuth callback URL, and generated `ADMIN_SESSION_SECRET`. `KICK_CHANNEL_SLUG` controls the live/offline check, channel link, and channel event subscription for your installation. `KICK_STREAMER_USERNAME` is optional and is used only as a display name; if empty, Kickbot derives it from the channel slug. `ADMIN_KICK_USER_IDS` controls who can administer your installation. The default data location is `%LOCALAPPDATA%\Kickbot`; set `KICKBOT_DATA_DIR` if you want another private folder.
5. Start Kickbot:

```powershell
.\.venv\Scripts\uvicorn.exe main:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000` on that computer. Keep the PowerShell window open while it runs. For unattended startup, create a Windows Task Scheduler task under your user account that runs the command above from the repository folder. Configure HTTPS and a reverse proxy before exposing the site outside your computer.

## Connect Kick accounts

1. Open the local or HTTPS Kickbot site and sign in with the broadcaster account. This account owns the channel and administers the bot.
2. Open the Kick account connection page and connect the dedicated bot account.
3. Add that bot account as a moderator in the broadcaster's Kick channel.
4. Verify that the bot can read and send messages. Configure optional webhooks, Discord, and donation integrations only if you use them.

The OAuth callback configured in the Kick developer application must exactly match `KICK_REDIRECT_URI`. Never paste a client secret or access token into an issue, chat, or public repository.

## Backups and updates

Back up the full data directory. It contains the database, settings, OAuth tokens, and uploaded files. Follow [UPDATE.md](UPDATE.md) before updating the Git checkout.
