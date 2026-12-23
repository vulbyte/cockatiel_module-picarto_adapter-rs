# picarto-adapter

A Cockatiel **input** adapter for [Picarto.tv](https://picarto.tv) chat. It
connects to Picarto's bot chat WebSocket, feeds chat messages into the engine's
pre-process pipeline, sends engine replies back to Picarto, and can delete a
message on the engine's request.

Scope is deliberately small: **chat ingest, send, delete**, plus best-effort
public stream start/end logging and viewer counts. Moderation, whispers, and
richer Picarto events are not implemented yet.

## Credentials

1. Create a Picarto bot OAuth token at
   <https://oauth.picarto.tv/chat/bot>.
2. Put the bot's username and token in either:
   - `config.json` → `module_specific.username` / `module_specific.oauth_token`
     (normally written by the engine/TUI), or
   - the `PICARTO_USERNAME` / `PICARTO_OAUTH_TOKEN` environment variables.

Non-empty values in `config.json` take precedence; environment variables are the
fallback. At startup the adapter logs the resolved username and whether each
credential came from `config` or `env` (never the token itself). If both are
missing, only one is set (partial credentials), or a credential is empty after
both sources, the adapter logs a clear error and exits nonzero, leaving the
engine to mark the module offline.

## Configuration

All keys live under `module_specific` in `config.json`:

| Key | Default | Meaning |
| --- | --- | --- |
| `username` | — | Picarto bot username (env `PICARTO_USERNAME`) |
| `oauth_token` | — | Bot OAuth token (env `PICARTO_OAUTH_TOKEN`) |
| `reconnect_base_secs` | `1` | First reconnect delay for Picarto and engine sockets |
| `reconnect_max_secs` | `30` | Maximum exponential backoff delay |
| `outbound_queue_cap` | `64` | Bounded engine→Picarto send queue size |
| `auth_timeout_secs` | `30` | Seconds to wait for the authentication frame after connecting |
| `stream_poll_interval_secs` | `30` | Public channel poll interval for stream start/end + viewers |

Sends are handed from the engine read loop to the Picarto task over a bounded
channel. If the queue is full the newest send is dropped with a warning; the
engine read loop is never blocked.

## Stream monitor

Every `stream_poll_interval_secs` the adapter calls the public channel endpoint
(`https://api.picarto.tv/api/v1/channel/name/<username>`) and reports viewers
via `ChannelStats`. On the offline→online transition it emits
`[stream-start] picarto: channel '...' went live at <last_live> — title: "..."`;
on online→offline it emits `[stream-end] picarto: channel '...' went offline at
<now>`. `last_live` (`YYYY-MM-DD HH:MM:SS`, assumed UTC) is normalized to ISO;
if missing, the current UTC time is used. Failed polls are skipped quietly.

## Protocol notes

- Endpoint:
  `wss://chat.picarto.tv/bot/username=<bot>&password=<oauth-token>`.
- The adapter sends `User-Agent: PTV-BOT-<username>` on the WebSocket handshake.
- Authentication succeeds on `{"t":"authentication","success":true}`. Auth
  failure, socket close, or connection error is treated as reconnectable with
  exponential backoff (clamped by `reconnect_max_secs`). If no auth frame
  arrives within `auth_timeout_secs`, the connect/auth wait is abandoned and
  the normal backoff applies (not the long auth-failure delay).
- Chat frames are `{"t":"c","m":[ ... ]}`. Picarto sometimes sends `m` as a
  single object instead of an array; both are handled.
- Each chat message object carries: `c` channel id, `rn` channel name,
  `rc` channel colour, `a` epoch-ms timestamp, `id` message id, `m` text,
  `u` user id, `n` username, `k` user colour, `i` avatar URL.
- Inbound messages become engine `MessagePreProcess` payloads with
  `platform: "picarto"`, the message text, user id (falling back to username),
  channel id (falling back to channel name), and the full message object as
  `raw_data` so ids/colours/avatars survive downstream.
- Send: `{"type":"chat","message":"..."}`.
- Delete: `{"type":"removeMessage","messageId":"...","channelId":"..."}`.
- On an engine `SendToPlatforms`, the adapter sends the chat message first when
  `msg` is non-empty, then the delete frame when `delete_message_id` is
  non-empty. With an empty `msg` it only deletes.

## Limitations

- No ban, timeout, moderator, whisper, or other rich event support yet.
- Picarto's chat-send frame does not take a channel: the bot always posts to its
  own channel. `SendToPlatforms.channel_id` is therefore ignored for chat sends,
  but is still used for `removeMessage`.
- Picarto rate-limits chat at roughly 20 messages per 30 seconds. The adapter
  logs send failures and does **not** retry them; a rate-limit lockout is
  visible in the logs only.
- Only text chat is handled. Non-chat Picarto frame types are ignored.
