// pixie patch — not part of upstream whatsmeow.
//
// Implements handling for the server's `companion_reg_refresh` notification
// during QR pairing. WA Web (handleCompanionReqRefreshNotification, module
// "serverNotifyCompanionRefresh") responds by regenerating its ADV secret key
// and re-rendering the QR with it. Upstream whatsmeow logs the notification as
// "Unhandled" and keeps the original ADV secret, so after the server's first
// refresh tick the QR on screen is stale and any scan — in particular the
// camera-open → re-scan flow — fails on the phone with "Check your connection".
//
// Keeping this in a separate file makes re-vendoring upstream easy: only the
// one-line dispatch case in notification.go and the pairRefs field/store in
// client.go + pair.go need re-applying alongside this file.

package whatsmeow

import (
	"context"

	"go.mau.fi/util/random"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types/events"
)

func (cli *Client) handleCompanionRegRefresh(ctx context.Context, node *waBinary.Node) {
	// Only relevant mid-pairing, before a scan lands. Once pair-success has
	// arrived (pairSuccessSeen, set before handlePair reads AdvSecretKey), or
	// the device is registered, stop rotating — otherwise we'd race the HMAC
	// verification in handlePair and break a legitimate pairing.
	if cli.Store.ID != nil || cli.pairSuccessSeen.Load() {
		return
	}
	cli.pairRefsLock.Lock()
	refs := cli.pairRefs
	cli.pairRefsLock.Unlock()
	if len(refs) == 0 {
		return
	}
	// Rotate the ADV secret. makeQRData reads cli.Store.AdvSecretKey live and
	// handlePairSuccess later signs with it, so an in-memory swap is enough —
	// the device row doesn't exist yet, nothing to persist.
	cli.Store.AdvSecretKey = random.Bytes(32)
	cli.Log.Debugf("companion_reg_refresh: rotated ADV secret, re-emitting %d QR code(s)", len(refs))
	cli.dispatchEvent(&events.QR{Codes: cli.buildQRCodes(refs)})
}
