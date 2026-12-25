package postgres

import (
	"testing"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/stretchr/testify/require"
)

func TestNextOccurrenceUsesLocalTime(t *testing.T) {
	s := contracts.Schedule{Expression: "0 8 * * *", Zone: "Europe/Prague"}
	next, err := nextOccurrence(s, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	require.Equal(t, 7, next.Hour())
}
