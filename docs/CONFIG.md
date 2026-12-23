# Configuration

Configuration is stored in a `config.json` file.

Available options:
- `clickhouseUrl` (string): Connection URL for Clickhouse. Note that it should start with the protocol (`http://`)
- `clickhouseDb` (string): Clickhouse database name.
- `clickhouseUsername` (string): Clickhouse username.
- `clickhousePassword` (string): Clickhouse password.
- `clickhouseFlushInterval` (number): Interval (in seconds) of how often messages should be flushed to the database. A lower value means that logs are available sooner at the expensive of higher database load. Defaults to 10.
- `listenAddress` (string): Listening address for the web server. Defaults to `0.0.0.0:8025`.
- `channels` (array of strings): List of channel ids to be logged.
- `clientId` (string): Twitch client id.
- `clientSecret` (string): Twitch client secret.
- `admins` (array of strings): List of usernames who are allowed to use administration commands.
- `optOut` (object of strings: booleans): List of user ids who opted out from being logged.
- `adminAPIKey` (string): API key for admin requests
- `rateLimit` (object, optional): Per-client request limit kept in Redis. Left out, nothing is limited.
  - `redisUrl` (string): Redis connection URL, for example `redis://redis:6379`.
  - `windowSeconds` (number): Length of the counting window. Defaults to 3600 (1 hour).
  - `maxRequests` (number): Requests a client may make in one window, after which it has to wait for the window to end. Defaults to 1000.
  - `banSeconds` (array of numbers): Ban clients that go over the limit, for this long on their 1st, 2nd, ... offense; the last entry repeats. Left out, nobody is banned.
  - `strikeMemorySeconds` (number): How long offenses are remembered. Defaults to 2592000 (30 days).
  - `trustCloudflare` (boolean): Read the client address from `CF-Connecting-IP`. Only turn this on when the server can be reached through Cloudflare alone, or anyone can pick their own address. Defaults to false.
  - `ipv6Prefix` (number): IPv6 clients are grouped by this network size. Defaults to 64.
  - `allowlist` (array of strings): Addresses or CIDR ranges that are never limited.
  - `exemptPaths` (array of strings): Path prefixes that are never limited. Defaults to `["/assets", "/docs", "/openapi.json", "/metrics", "/capabilities"]`.
  - `redisTimeoutMs` (number): How long to wait for Redis before letting a request through. Defaults to 250.

  Requests sending the admin API key in `X-Api-Key` are never limited. If Redis can't be reached, requests are let through.

  The limit counts requests, not how much they return. A `from` and `to` range for channel or user logs can be at most 31 days long, with or without `rateLimit`. A search returns at most 1000 results, with `offset` to get the next ones.

Example config:
```json
{
  "clickhouseUrl": "http://clickhouse:8123",
  "clickhouseDb": "rustlog",
  "clickhouseUsername": "user",
  "clickhousePassword": "SuperSecretPassword",
  "listenAddress": "0.0.0.0:8025",
  "channels": ["12345"],
  "clientID": "id",
  "clientSecret": "secret",
  "admins": [],
  "optOut": {},
  "adminAPIKey": "verysecurekey",
  "rateLimit": {
    "redisUrl": "redis://redis:6379",
    "trustCloudflare": true,
    "allowlist": ["203.0.113.10"]
  }
}
```

## Opt out page

The page at `/` lets people opt out in two ways: with a code they type in a logged chat, or by signing in with Twitch.

Signing in uses the Twitch app of `clientID`, so the page's address has to be one of that app's OAuth Redirect URLs in the [Twitch developer console](https://dev.twitch.tv/console/apps), with the slash at the end: `https://logs.example.com/`, and `http://localhost:8025/` to try it locally.

It asks for no scopes and uses the implicit grant flow, so Twitch gives the token to the browser and not to rustlog. When the user confirms, the page sends the token to `POST /optout/twitch` once, rustlog asks Twitch whose it is, and the page revokes it afterwards. rustlog doesn't store or log it.
