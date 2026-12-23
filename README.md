# astrachat-gm

The Google Messages helper of AstraChat: a small program that connects to Google Messages on the owner's Android
phone the way messages.google.com does (SMS and RCS; the phone stays the device that sends and receives), and talks to
AstraChat over its standard input and output, one JSON object per line. The protocol is described at the top of
`main.go`.

- Licence: AGPL-3.0 (`LICENSE`), because it is built with libgm from mautrix-gmessages (AGPL-3.0). AstraChat is a
  separate, closed program that only starts this one (ADR 0006 in the AstraChat repository).
- Pairing uses the owner's Google account: the cookies of the accounts.google.com sign-in made in AstraChat's window
  come over stdin, then the owner taps the emoji shown by AstraChat in Google Messages on the phone. When Google asks
  for it, AstraChat runs libgm's BotGuard script (command `botguardScript`) in its sign-in window and sends its token.
- The session (keys, tokens and those cookies) goes back to AstraChat, which keeps it encrypted; the helper never
  writes it to disk. When Google refreshes it the helper sends the new one back over stdout.
- The helper writes nothing to logs or stderr: message content never leaves the pipe.
- Unofficial: Google may end the session or limit accounts that use unofficial clients. AstraChat marks it as beta.

## Build

```powershell
tools/Build-GoogleMessagesHelper.ps1   # in the AstraChat repository; writes helpers/gmessages/bin/astrachat-gm.exe
```

or directly, with the Go version named in `go.mod`:

```powershell
go build -trimpath -ldflags "-s -w" -o bin/astrachat-gm.exe .
```
