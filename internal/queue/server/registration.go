package server

import (
	"fmt"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"go.uber.org/zap"
)

// RegisteredHandler pairs a queue name with its lazy handler factory. Keeping
// the name outside the lazy value lets the server exclude an externally-owned
// queue without realizing any of that handler's dependencies.
type RegisteredHandler struct {
	Name    string
	Handler lazy.Lazy[handler.Handler]
}

func resolveHandlers(
	registrations []RegisteredHandler,
	disabledQueues []string,
	logger *zap.SugaredLogger,
) ([]handler.Handler, error) {
	enabled, disabled, err := selectHandlerRegistrations(registrations, disabledQueues)
	if err != nil {
		return nil, err
	}

	logDisabledQueues(logger, disabled)

	return realizeHandlers(enabled)
}

func selectHandlerRegistrations(
	registrations []RegisteredHandler,
	disabledQueues []string,
) ([]RegisteredHandler, []string, error) {
	registered := make(map[string]struct{}, len(registrations))

	for _, registration := range registrations {
		if strings.TrimSpace(registration.Name) == "" {
			return nil, nil, fmt.Errorf("queue handler registration has a blank name")
		}
		if registration.Handler == nil {
			return nil, nil, fmt.Errorf(
				"queue handler %q has a nil factory",
				registration.Name,
			)
		}
		if _, exists := registered[registration.Name]; exists {
			return nil, nil, fmt.Errorf(
				"queue handler %q is registered more than once",
				registration.Name,
			)
		}

		registered[registration.Name] = struct{}{}
	}

	disabled := make(map[string]struct{}, len(disabledQueues))

	for _, queueName := range disabledQueues {
		if strings.TrimSpace(queueName) == "" {
			return nil, nil, fmt.Errorf("queue_server.disabled_queues contains a blank queue name")
		}
		if _, exists := disabled[queueName]; exists {
			return nil, nil, fmt.Errorf(
				"queue_server.disabled_queues contains duplicate queue %q",
				queueName,
			)
		}
		if _, exists := registered[queueName]; !exists {
			return nil, nil, fmt.Errorf(
				"queue_server.disabled_queues contains unknown queue %q",
				queueName,
			)
		}

		disabled[queueName] = struct{}{}
	}

	enabled := make([]RegisteredHandler, 0, len(registrations)-len(disabled))

	for _, registration := range registrations {
		if _, isDisabled := disabled[registration.Name]; !isDisabled {
			enabled = append(enabled, registration)
		}
	}

	return enabled, append([]string(nil), disabledQueues...), nil
}

// selectStandbyQueues validates the standby list against registrations that
// selectHandlerRegistrations has already accepted, and returns the standby set.
// Like that selection, it realizes no handler.
func selectStandbyQueues(
	registrations []RegisteredHandler,
	disabledQueues []string,
	standbyQueues []string,
	standbyLag time.Duration,
) (map[string]struct{}, error) {
	if standbyLag <= 0 {
		return nil, fmt.Errorf("queue_server.standby_lag must be positive, got %s", standbyLag)
	}

	registered := make(map[string]struct{}, len(registrations))

	for _, registration := range registrations {
		registered[registration.Name] = struct{}{}
	}

	disabled := make(map[string]struct{}, len(disabledQueues))

	for _, queueName := range disabledQueues {
		disabled[queueName] = struct{}{}
	}

	standby := make(map[string]struct{}, len(standbyQueues))

	for _, queueName := range standbyQueues {
		if strings.TrimSpace(queueName) == "" {
			return nil, fmt.Errorf("queue_server.standby_queues contains a blank queue name")
		}

		if _, exists := standby[queueName]; exists {
			return nil, fmt.Errorf(
				"queue_server.standby_queues contains duplicate queue %q",
				queueName,
			)
		}

		if _, exists := registered[queueName]; !exists {
			return nil, fmt.Errorf(
				"queue_server.standby_queues contains unknown queue %q",
				queueName,
			)
		}

		if _, exists := disabled[queueName]; exists {
			return nil, fmt.Errorf(
				"queue %q is in both queue_server.disabled_queues and queue_server.standby_queues",
				queueName,
			)
		}

		standby[queueName] = struct{}{}
	}

	return standby, nil
}

func realizeHandlers(registrations []RegisteredHandler) ([]handler.Handler, error) {
	handlers := make([]handler.Handler, 0, len(registrations))

	for _, registration := range registrations {
		h, err := registration.Handler.Get()
		if err != nil {
			return nil, fmt.Errorf("realizing queue handler %q: %w", registration.Name, err)
		}
		if h.Queue != registration.Name {
			return nil, fmt.Errorf(
				"queue handler registration name %q does not match realized queue %q",
				registration.Name,
				h.Queue,
			)
		}

		handlers = append(handlers, h)
	}

	return handlers, nil
}

func logDisabledQueues(logger *zap.SugaredLogger, disabledQueues []string) {
	for _, queueName := range disabledQueues {
		logger.Infow("queue handler disabled", "queue", queueName)
	}
}

// logStandbyQueues logs the lag as a string, so the line reads the same with
// the JSON encoder (which would otherwise print seconds) and the console one.
func logStandbyQueues(logger *zap.SugaredLogger, standbyQueues []string, standbyLag time.Duration) {
	for _, queueName := range standbyQueues {
		logger.Infow("queue handler on standby", "queue", queueName, "lag", standbyLag.String())
	}
}
