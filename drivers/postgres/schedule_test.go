package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/models"
)

func TestNextOccurrenceUsesLocalTime(t *testing.T) {
	s := models.Schedule{Expression: "0 8 * * *", Zone: "Europe/Prague"}
	next, err := nextOccurrence(s, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	require.Equal(t, 7, next.Hour())
}
