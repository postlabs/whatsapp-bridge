// Diagnostic: print the exact DeviceProps + UserAgent that our bridge
// sends to WA, after applying the same Chrome-on-Windows tweaks
// session.go applies on boot. Compare against a captured WA Web
// handshake to find field-level drift.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"go.mau.fi/whatsmeow"
	waCompanionReg "go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
)

func main() {
	store.SetOSInfo("Windows", [3]uint32{10, 0, 22631})
	chrome := waCompanionReg.DeviceProps_CHROME
	store.DeviceProps.PlatformType = &chrome

	if latest, err := whatsmeow.GetLatestVersion(context.Background(), nil); err != nil {
		fmt.Fprintf(os.Stderr, "GetLatestVersion failed: %v\n", err)
	} else {
		store.SetWAVersion(*latest)
	}

	ua := store.BaseClientPayload.UserAgent
	dp := store.DeviceProps

	out := map[string]any{
		"WAVersion": store.GetWAVersion().String(),
		"UserAgent": map[string]any{
			"Platform":                    ua.GetPlatform().String(),
			"ReleaseChannel":              ua.GetReleaseChannel().String(),
			"AppVersion":                  fmt.Sprintf("%d.%d.%d", ua.AppVersion.GetPrimary(), ua.AppVersion.GetSecondary(), ua.AppVersion.GetTertiary()),
			"Mcc":                         ua.GetMcc(),
			"Mnc":                         ua.GetMnc(),
			"OsVersion":                   ua.GetOsVersion(),
			"Manufacturer":                ua.GetManufacturer(),
			"Device":                      ua.GetDevice(),
			"OsBuildNumber":               ua.GetOsBuildNumber(),
			"LocaleLanguageIso6391":       ua.GetLocaleLanguageIso6391(),
			"LocaleCountryIso31661Alpha2": ua.GetLocaleCountryIso31661Alpha2(),
		},
		"DeviceProps": map[string]any{
			"Os":           dp.GetOs(),
			"Version":      fmt.Sprintf("%d.%d.%d", dp.Version.GetPrimary(), dp.Version.GetSecondary(), dp.Version.GetTertiary()),
			"PlatformType": dp.GetPlatformType().String(),
		},
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}
