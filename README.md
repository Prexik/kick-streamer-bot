# Kickbot

Kickbot is a self-hosted bot and community website for Kick streamers. It connects a broadcaster account and a separate bot account, reads the configured channel's chat and events, and provides an administration dashboard, a public points leaderboard, community features, and OBS overlays.

## Support the project

Kickbot is free to use. If you would like to support its development, you can use either option below. Support is voluntary and does not unlock paid features.

<table>
  <tr>
    <td valign="middle">
      <a href="https://www.paypal.com/cgi-bin/webscr?cmd=_donations&amp;business=prexik605%40icloud.com&amp;currency_code=EUR&amp;item_name=Kickbot%20development%20support">
        <img alt="Support Kickbot development with PayPal" src="https://img.shields.io/badge/Support%20with-PayPal-00457C?logo=paypal&amp;logoColor=white">
      </a>
    </td>
    <td>
      <img alt="Revolut support QR code" src="assets/revolut-support-qr.png" width="550">
    </td>
  </tr>
</table>

## Report bugs and request features

Found a bug or have an idea for an improvement? [Open a GitHub issue](https://github.com/Prexik/kick-streamer-bot/issues/new/choose) and choose **Bug report** or **Feature request**. Search existing issues first to avoid duplicates. Include steps to reproduce a bug and the Kickbot version, operating system, and relevant logs. Remove passwords, OAuth credentials, tokens, cookies, and personal data before posting. Never attach your `.env` file or database.



## Features

- Kick OAuth sign-in for the broadcaster, bot, and viewers
- Live/offline status for the channel configured by the installer
- Chat commands, per-user cooldowns, automatic messages, and timers
- Configurable points, ranks, profiles, watch-time statistics, and public leaderboard
- Event rewards for follows, subscriptions, gifted subscriptions, Kicks, channel reward redemptions, and optional BotRix donations
- Spam and link moderation, moderator permissions, and temporary link passes
- Mini-games: duels, dice, roulette, and heists
- Wager-based polls and timed reward codes with OBS browser overlays
- Community reward shop with stock management and order fulfillment history
- Discord live notifications, editable homepage content, and configurable point names
- Access control for administration sections and change history
- SQLite storage for settings, accounts, rewards, and activity
- Runtime data and uploads stored outside the Git checkout so code updates preserve them

## Requirements

- Python 3.11 or newer
- A Linux server (Debian or Ubuntu recommended) or Windows 10/11 computer
- A Kick broadcaster account and a separate Kick account for the bot
- A Kick developer application for OAuth
- HTTPS and a reverse proxy before making the website public

Kick API features and permission scopes can change. Check the current requirements in Kick's developer portal and in Kickbot's connection screen when setting up your application.

## Quick start: Linux

The detailed Linux and Windows guides are in [INSTALL.md](INSTALL.md). For a quick Linux setup:

```sh
sudo apt update
sudo apt install -y git python3 python3-venv python3-pip
git clone https://github.com/Prexik/kick-streamer-bot.git
cd kick-streamer-bot
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Edit `.env` with your own channel, account IDs, OAuth credentials, public callback URL, and a long random admin session secret. Then start the app locally:

```sh
.venv/bin/uvicorn main:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000` on the server for initial setup. For an always-on server, create a systemd service as shown in [INSTALL.md](INSTALL.md). Do not expose port 8000 directly to the internet.

## Quick start: Windows

Install Git for Windows and Python 3.11 or newer, then run in PowerShell:

```powershell
git clone https://github.com/Prexik/kick-streamer-bot.git
Set-Location .\kick-streamer-bot
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Edit `.env`, then start Kickbot:

```powershell
.\.venv\Scripts\uvicorn.exe main:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000`. Keep the PowerShell window open while Kickbot is running. See [INSTALL.md](INSTALL.md) for Task Scheduler and HTTPS guidance.

## Configure your own channel

Every installation must use its own values. The live/offline indicator, public Kick link, channel event subscription, and stream notifications use the channel configured in `.env`; they are not tied to the project author's channel.

Important `.env` settings:

| Setting | Purpose |
| --- | --- |
| `KICK_CHANNEL_SLUG` | Kick channel slug to monitor and connect events to, for example `my-channel` |
| `KICK_STREAMER_USERNAME` | Optional display name for the broadcaster; defaults to the channel slug |
| `KICK_BOT_USERNAME` | Username of the separate bot account |
| `KICK_BROADCASTER_USER_ID` | Optional numeric broadcaster ID override |
| `KICK_BOT_USER_ID` | Optional numeric bot account ID override |
| `ADMIN_KICK_USER_IDS` | Comma-separated Kick user IDs allowed to administer this installation |
| `KICK_CLIENT_ID` / `KICK_CLIENT_SECRET` | OAuth credentials from your Kick developer application |
| `KICK_REDIRECT_URI` | Exact public OAuth callback URL registered in your Kick application |
| `ADMIN_SESSION_SECRET` | Long random secret used to protect administration sessions |
| `KICKBOT_DATA_DIR` | Optional location for the database, tokens, settings, and uploads |
| `BOTRIX_DONATION_TOKEN` | Optional shared secret for validating BotRix donation webhooks |

Connect the broadcaster account first, then connect the separate bot account and give it moderator access in the broadcaster's channel. Never publish your `.env`, OAuth tokens, database, or uploaded files.

For BotRix donations, set a private `BOTRIX_DONATION_TOKEN` and configure the BotRix webhook URL as `https://your-domain.example/webhook/botrix/donation`. Use the same token in BotRix. This build currently accepts donation events reported in CZK. Donor points are awarded only when the donor username matches an existing leaderboard account.

## Persistent data and updates

By default, runtime data is kept outside the repository:

- Linux: `~/.local/share/kickbot/`
- Windows: `%LOCALAPPDATA%\Kickbot\`
- Any platform: set `KICKBOT_DATA_DIR` to a private directory of your choice

Back up this data directory before updating. To update the application code, use Git from the project directory:

```sh
git pull --ff-only
```

Then install any changed dependencies and restart the service. Detailed steps and a backup reminder are in [UPDATE.md](UPDATE.md). Do not overwrite `.env` or delete the data directory during an update.

## Security checklist

- Keep `.env`, the data directory, OAuth tokens, backups, and uploads private.
- Use a unique, long `ADMIN_SESSION_SECRET` and restrict access with `ADMIN_KICK_USER_IDS`.
- Run the service as a non-administrator account.
- Put a public installation behind HTTPS and a properly configured reverse proxy.
- Do not expose the application server port directly to the internet.
- Review permissions requested by the Kick developer application and grant only what the installation needs.
- Back up the data directory and test restoring a backup before relying on it.

## Troubleshooting

- **The live indicator is unknown or incorrect:** check `KICK_CHANNEL_SLUG`, the OAuth connection, network access to Kick, and the service logs.
- **The bot cannot read or send chat messages:** verify the bot account is connected, is a moderator in the configured channel, and has the required Kick permissions.
- **OAuth fails:** confirm that `KICK_REDIRECT_URI` exactly matches the callback URL in the Kick developer application, including scheme, hostname, path, and trailing slash.
- **The website is not reachable remotely:** check the reverse proxy and HTTPS certificate. Keep the application bound to localhost when the proxy is on the same machine.
- **The service does not start:** inspect `systemctl status kickbot` and `journalctl -u kickbot`; on Windows, review the PowerShell output.

## License

Kickbot is distributed under the MIT License. See [LICENSE](LICENSE).
