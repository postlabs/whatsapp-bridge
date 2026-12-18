package main

// Cgo c-shared wire layer. Python loads pixie_wa.dll via ctypes and
// drives this surface.
//
// All exported functions return JSON-as-cstring. Callers must release
// the returned pointer via pixie_wa_free — the buffer lives on the
// DLL's libc heap, which on Windows may differ from the caller's.

/*
#include <stdlib.h>

typedef void (*event_cb)(const char* name, const char* data_json);

// Tiny helper so Go can invoke a C function pointer. cgo can't call
// `event_cb(name, data)` directly.
static inline void pixie_wa_invoke_event_cb(event_cb cb, const char* name, const char* data) {
    if (cb != NULL) {
        cb(name, data);
    }
}
*/
import "C"

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"unsafe"
)

var (
	sessMu  sync.Mutex
	sess    *session
	eventCB atomic.Pointer[C.event_cb]
)

// recoverGoroutine is the panic firewall for any goroutine we spawn
// inside this DLL. Without it, an unhandled panic in any goroutine
// would take the entire host process (Python / Mojo backend) down.
//
// This catches panics in *our* code. whatsmeow's internal goroutines
// can still panic; those are rare in practice and treated as upstream
// bugs to fix rather than mask.
func recoverGoroutine(where string) {
	if r := recover(); r != nil {
		emitEvent("warn", map[string]any{
			"where":  where,
			"panic":  fmt.Sprintf("%v", r),
			"source": "recoverGoroutine",
		})
	}
}

// emitEvent dispatches an async event to the Python-registered callback.
// No-op if no callback is registered yet.
//
// Callback fires on whatever goroutine triggered the event. Python's
// CFUNCTYPE handler must be threadsafe — ctypes acquires the GIL on
// callback entry.
func emitEvent(name string, data any) {
	cbp := eventCB.Load()
	if cbp == nil {
		return
	}
	b, err := json.Marshal(data)
	if err != nil {
		b = []byte(`{}`)
	}
	cName := C.CString(name)
	cData := C.CString(string(b))
	defer C.free(unsafe.Pointer(cName))
	defer C.free(unsafe.Pointer(cData))
	C.pixie_wa_invoke_event_cb(*cbp, cName, cData)
}

//export pixie_wa_register_event_cb
func pixie_wa_register_event_cb(cb C.event_cb) {
	eventCB.Store(&cb)
}

//export pixie_wa_init
func pixie_wa_init(sessionDB *C.char) (out *C.char) {
	defer func() {
		if r := recover(); r != nil {
			out = jsonCStr(errPayload("PANIC", fmt.Sprintf("init panic: %v", r)))
		}
	}()
	sessMu.Lock()
	defer sessMu.Unlock()
	if sess != nil {
		return jsonCStr(map[string]any{"ok": true, "already_initialized": true})
	}
	dbPath := C.GoString(sessionDB)
	if dbPath == "" {
		return jsonCStr(errPayload("CONFIG", "session db path required"))
	}
	s, err := run(dbPath)
	if err != nil {
		return jsonCStr(errPayload("STARTUP", err.Error()))
	}
	sess = s
	return jsonCStr(map[string]any{"ok": true})
}

//export pixie_wa_call
func pixie_wa_call(reqJSON *C.char) (out *C.char) {
	defer func() {
		if r := recover(); r != nil {
			out = jsonCStr(respPayload(false, nil, &rpcErr{
				Code:    "PANIC",
				Message: fmt.Sprintf("call panic: %v", r),
			}))
		}
	}()
	sessMu.Lock()
	s := sess
	sessMu.Unlock()
	if s == nil {
		return jsonCStr(respPayload(false, nil, &rpcErr{
			Code:    "NOT_INITIALIZED",
			Message: "call pixie_wa_init first",
		}))
	}
	var req request
	if err := json.Unmarshal([]byte(C.GoString(reqJSON)), &req); err != nil {
		return jsonCStr(respPayload(false, nil, &rpcErr{
			Code:    "PARSE",
			Message: err.Error(),
		}))
	}
	result, rerr := s.handle(req)
	return jsonCStr(respPayload(rerr == nil, result, rerr))
}

//export pixie_wa_shutdown
func pixie_wa_shutdown() {
	defer func() {
		_ = recover() // best-effort; shutdown should never fail loud
	}()
	sessMu.Lock()
	defer sessMu.Unlock()
	if sess == nil {
		return
	}
	sess.shutdown()
	sess = nil
}

//export pixie_wa_free
func pixie_wa_free(p *C.char) {
	if p != nil {
		C.free(unsafe.Pointer(p))
	}
}

// jsonCStr marshals any payload to a C-allocated JSON string. Caller
// must release via pixie_wa_free.
func jsonCStr(payload any) *C.char {
	b, err := json.Marshal(payload)
	if err != nil {
		return C.CString(`{"ok":false,"error":{"code":"MARSHAL","message":"marshal failed"}}`)
	}
	return C.CString(string(b))
}

func errPayload(code, msg string) map[string]any {
	return map[string]any{
		"ok":    false,
		"error": map[string]any{"code": code, "message": msg},
	}
}

func respPayload(ok bool, result any, rerr *rpcErr) response {
	r := response{OK: ok}
	if ok {
		r.Result = result
	} else {
		r.Error = rerr
	}
	return r
}
