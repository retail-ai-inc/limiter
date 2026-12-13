// Package socket handles aborting connections during shutdown or failed exchanges.
package socket

import (
	"crypto/tls"
	"net"
	"time"
)

// Close interrupts all I/O. TLS Close can wait while writing close_notify even
// after SetDeadline, because it replaces the write deadline internally. Closing
// its underlying connection avoids that wait. Framed RPCs do not use TLS EOF as
// a successful message delimiter, so an interrupted reply remains an error.
func Close(c net.Conn) {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	_ = c.SetDeadline(time.Now())
	_ = c.Close()
}
