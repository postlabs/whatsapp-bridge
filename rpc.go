package main

// Wire types — shared between the cgo export layer and op handlers.
// JSON shapes match whatsapp/exportable/client.py.

import "encoding/json"

type request struct {
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args"`
}

type response struct {
	OK     bool    `json:"ok"`
	Result any     `json:"result,omitempty"`
	Error  *rpcErr `json:"error,omitempty"`
}

type event struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

type rpcErr struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
