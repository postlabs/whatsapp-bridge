# whatsapp-bridge

The source of `pixie_wa.dll`, the WhatsApp bridge that the Toast WhatsApp kit loads.

The DLL is a Go program built as a C shared library. It links
[whatsmeow](https://github.com/tulir/whatsmeow) to speak WhatsApp's multi-device protocol, keeps the session and the
message history in a SQLite file the caller names, and exposes five C functions:

| function | what it does |
|---|---|
| `pixie_wa_init(sessionDB)` | opens the session database and starts the client |
| `pixie_wa_call(reqJSON)` | runs one request (JSON in, JSON out) |
| `pixie_wa_register_event_cb(cb)` | registers the callback that receives events (QR codes, messages, connection state) |
| `pixie_wa_shutdown()` | disconnects and closes the database |
| `pixie_wa_free(p)` | frees a string the DLL returned |

`export.go` holds that surface; `rpc.go` and `wire.go` hold the request and response shapes.

## Build

Needs Go 1.26.3 or later and a mingw-w64 `gcc` on `PATH` (cgo). On Windows:

```
build.bat
```

or, on any shell:

```
CGO_ENABLED=1 go build -buildvcs=false -buildmode=c-shared -ldflags "-s -w" -o bin/pixie_wa.dll .
```

The output is `bin/pixie_wa.dll` and its header `bin/pixie_wa.h`. `go.sum` pins every dependency; `go version -m
bin/pixie_wa.dll` lists the modules a built DLL carries.

`cmd/dump_payload` is a diagnostic that prints the device properties the bridge sends at registration:
`go run ./cmd/dump_payload`.

## The modified whatsmeow

`third_party/whatsmeow` is whatsmeow at upstream commit `9ff5508a26c2`
(`v0.0.0-20260531220358-9ff5508a26c2`), with one change: a QR code is issued again when the server refreshes the
companion registration during pairing. `go.mod` replaces `go.mau.fi/whatsmeow` with this copy.

- added: `companion_refresh.go`
- changed: `client.go`, `notification.go`, `pair.go`, `qrchan.go` (each change is marked `pixie patch`)

Every other file there is upstream's, byte for byte.

## License

The bridge is licensed under the GNU General Public License, version 3 (`LICENSE`). It links
[go.mau.fi/libsignal](https://pkg.go.dev/go.mau.fi/libsignal), which is GPL-3.0.

`third_party/whatsmeow` stays under the Mozilla Public License 2.0 (`third_party/whatsmeow/LICENSE`), and so do the
changes made to it here.

This project is not affiliated with or endorsed by WhatsApp or Meta.
