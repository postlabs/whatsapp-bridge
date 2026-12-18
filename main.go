// pixie_wa — WhatsApp bridge.
//
// Built as a c-shared DLL (buildmode=c-shared). The cgo export surface
// lives in export.go; Python loads pixie_wa.dll via ctypes and drives
// it through pixie_wa_init / pixie_wa_call / pixie_wa_register_event_cb
// / pixie_wa_shutdown. Wire JSON shapes match
// whatsapp/exportable/client.py.
//
// main() is required by the Go compiler for `package main` but is never
// invoked when the binary is a c-shared library.
package main

func main() {}
