package utils

import (
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestCustomFormatterIncludesSortedStructuredFields(t *testing.T) {
	entry := &logrus.Entry{
		Logger: logrus.New(),
		Data: logrus.Fields{
			"transport":     "TCP",
			"event":         "control_channel_lost",
			"failure_count": 3,
		},
		Time:    time.Date(2026, time.December, 30, 12, 0, 0, 0, time.UTC),
		Level:   logrus.WarnLevel,
		Message: "control channel lost",
	}
	formatted, err := (&CustomFormatter{}).Format(entry)
	if err != nil {
		t.Fatalf("format log entry: %v", err)
	}
	got := string(formatted)
	want := "control channel lost event=\"control_channel_lost\" failure_count=\"3\" transport=\"TCP\""
	if !strings.Contains(got, want) {
		t.Fatalf("formatted log missing sorted structured fields: %q", got)
	}
}

func TestCustomFormatterQuotesWhitespaceInFieldValues(t *testing.T) {
	entry := &logrus.Entry{
		Logger:  logrus.New(),
		Data:    logrus.Fields{"reason": "connection timed out"},
		Time:    time.Date(2026, time.December, 30, 12, 0, 0, 0, time.UTC),
		Level:   logrus.WarnLevel,
		Message: "recovery",
	}
	formatted, err := (&CustomFormatter{}).Format(entry)
	if err != nil {
		t.Fatalf("format log entry: %v", err)
	}
	if !strings.Contains(string(formatted), `reason="connection timed out"`) {
		t.Fatalf("field value was not quoted: %q", formatted)
	}
}
