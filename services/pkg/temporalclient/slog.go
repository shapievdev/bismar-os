package temporalclient

import (
	"log/slog"

	temporallog "go.temporal.io/sdk/log"
)

// slogAdapter routes Temporal SDK logs into the service's structured logger so
// that worker output lands in Loki with the same labels as everything else.
type slogAdapter struct {
	log *slog.Logger
}

func newSlogAdapter(log *slog.Logger) temporallog.Logger {
	if log == nil {
		log = slog.Default()
	}
	return &slogAdapter{log: log.With(slog.String("component", "temporal-sdk"))}
}

func (a *slogAdapter) Debug(msg string, keyvals ...any) {
	a.log.Debug(msg, keyvals...)
}

func (a *slogAdapter) Info(msg string, keyvals ...any) {
	a.log.Info(msg, keyvals...)
}

func (a *slogAdapter) Warn(msg string, keyvals ...any) {
	a.log.Warn(msg, keyvals...)
}

func (a *slogAdapter) Error(msg string, keyvals ...any) {
	a.log.Error(msg, keyvals...)
}
