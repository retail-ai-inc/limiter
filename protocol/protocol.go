// Package protocol defines the version-one TCP binary wire contract.
package protocol

import (
	"strings"
	"unicode/utf8"
)

const (
	MaxBatchItems    = 128
	MaxBodyBytes     = 1 << 20
	MaxClientIDBytes = 256
)

type Check struct {
	ClientID string `json:"clientId"`
}
type Request struct {
	Checks []Check `json:"checks"`
}
type Decision struct {
	ClientID     string `json:"clientId"`
	Allowed      bool   `json:"allowed"`
	Remaining    int    `json:"remaining"`
	RetryAfterMs int64  `json:"retryAfterMs"`
}

func ValidClientID(id string) bool {
	return len(id) <= MaxClientIDBytes && strings.TrimSpace(id) != "" && utf8.ValidString(id)
}
