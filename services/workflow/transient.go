package workflow

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"strings"
)

// IsTransient reports connection failures and retryable PostgreSQL conditions.
// Domain errors and caller deadlines are not retryable by default.
func IsTransient(err error) bool {
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) {
		return true
	}
	var op *net.OpError
	if errors.As(err, &op) {
		return true
	}
	var state interface{ SQLState() string }
	if !errors.As(err, &state) {
		return false
	}
	code := state.SQLState()
	switch code {
	case "40001", "40P01", "55P03", "57P01", "57P02", "57P03", "53300":
		return true
	}
	return strings.HasPrefix(code, "08")
}
