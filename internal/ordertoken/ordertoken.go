// Package ordertoken signs and verifies the order tokens that authorize paid runs
package ordertoken

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/solana"
	"github.com/bugnet-sh/bugnet-router/internal/wallet"
)

// Kind says whether a token starts a sandbox or extends one
type Kind string

// Token kinds
const (
	KindStart  Kind = "start"
	KindExtend Kind = "extend"
)

// Verify failures
var (
	ErrMalformed    = errors.New("ordertoken: malformed token")
	ErrBadSignature = errors.New("ordertoken: bad signature")
	ErrExpired      = errors.New("ordertoken: expired")
	ErrBadKind      = errors.New("ordertoken: bad kind")
)

const (
	prefix  = "v1."
	context = "bugnet-order-v1."
)

var b64 = base64.RawURLEncoding

// Claims is the signed payload of an order token
type Claims struct {
	OrderID      string    `json:"order_id"`
	Kind         Kind      `json:"kind"`
	PackageID    string    `json:"package_id"`
	AmountMicros int64     `json:"amount_micros"`
	ExpiresAt    time.Time `json:"expires_at"`
	HandleSHA256 string    `json:"handle_sha256,omitempty"` // hex, extend tokens only
	// Payer is the base58 Solana address that paid, empty when Payments sent none
	Payer string `json:"payer,omitempty"`
	// FeePayer is the payment requirements' extra.feePayer, the facilitator's address
	FeePayer string `json:"fee_payer,omitempty"`
	// Tx is the base58 signature of the payment's transaction
	Tx string `json:"tx,omitempty"`
	// AllowanceMicros is the x402 allowance inside AmountMicros, start tokens only
	AllowanceMicros int64 `json:"allowance_micros,omitempty"`
	// FeeMicros is the x402 session fee inside AmountMicros, start tokens only
	FeeMicros int64 `json:"fee_micros,omitempty"`
	// IssuedAt is when Payments signed the token after settlement, the start of the 5 s target
	IssuedAt *time.Time `json:"issued_at,omitempty"`
	// Minutes is the paid minutes of a start, nil for its package's own; start tokens only
	Minutes *int `json:"minutes,omitempty"`
}

// maxMinutes is the longest minutes claim, since Payments signs at most 1440
const maxMinutes = 1440

// WindowMinutes is the start's paid minutes, own when the token claims none
func (c Claims) WindowMinutes(own int) int {
	if c.Minutes == nil {
		return own
	}
	return *c.Minutes
}

// paidWindow is how long before an order arrives its issued_at still counts as the payment time
const paidWindow = 60 * time.Second

// PaidAt is when the order was paid as the 5 s target measures it, and whether the claim was
// usable
//
// An issued_at in the 60 s before created is the payment time. A later one means the clocks
// differ and an earlier one that the agent came back late, and neither is used, so created stands
// in and ok is false. A token without the claim gives created and true.
func (c Claims) PaidAt(created time.Time) (paid time.Time, ok bool) {
	if c.IssuedAt == nil {
		return created, true
	}
	at := *c.IssuedAt
	if at.After(created) || at.Before(created.Add(-paidWindow)) {
		return created, false
	}
	return at, true
}

// PackageMicros is what the order paid for its package, the x402 allowance and fee left out
func (c Claims) PackageMicros() int64 {
	return c.AmountMicros - c.AllowanceMicros - c.FeeMicros
}

// Sign encodes and signs claims
func Sign(priv ed25519.PrivateKey, c Claims) (string, error) {
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	seg := b64.EncodeToString(payload)
	sig := ed25519.Sign(priv, []byte(context+seg))
	return prefix + seg + "." + b64.EncodeToString(sig), nil
}

// Verify checks a token's signature, claims and expiry
func Verify(pub ed25519.PublicKey, token string, now time.Time) (Claims, error) {
	var c Claims
	rest, ok := strings.CutPrefix(token, prefix)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return c, ErrMalformed
	}
	parts := strings.Split(rest, ".")
	if len(parts) != 2 {
		return c, ErrMalformed
	}
	sig, err := b64.DecodeString(parts[1])
	if err != nil {
		return c, ErrMalformed
	}
	if !ed25519.Verify(pub, []byte(context+parts[0]), sig) {
		return c, ErrBadSignature
	}
	payload, err := b64.DecodeString(parts[0])
	if err != nil {
		return c, ErrMalformed
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Claims{}, ErrMalformed
	}
	if c.Kind != KindStart && c.Kind != KindExtend {
		return Claims{}, ErrBadKind
	}
	if c.Kind == KindExtend && c.HandleSHA256 == "" || !payment(c) {
		return Claims{}, ErrMalformed
	}
	if !now.Before(c.ExpiresAt) {
		return Claims{}, ErrExpired
	}
	return c, nil
}

// payment reports whether the payment and minutes claims are well formed, each one optional
func payment(c Claims) bool {
	for _, addr := range []string{c.Payer, c.FeePayer} {
		if _, err := wallet.ParseSolana(addr); addr != "" && err != nil {
			return false
		}
	}
	// A signature is checked by decoding, since one of 64 bytes may be 86 to 88 characters
	if _, ok := solana.Signature(c.Tx); c.Tx != "" && !ok {
		return false
	}
	if (c.AllowanceMicros != 0 || c.FeeMicros != 0 || c.Minutes != nil) && c.Kind != KindStart {
		return false
	}
	if c.Minutes != nil && (*c.Minutes < 1 || *c.Minutes > maxMinutes) {
		return false
	}
	if c.AllowanceMicros < 0 || c.AllowanceMicros > c.AmountMicros {
		return false
	}
	return c.FeeMicros >= 0 && c.FeeMicros <= c.AmountMicros-c.AllowanceMicros
}
