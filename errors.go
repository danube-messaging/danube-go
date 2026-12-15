package danube

import (
	"errors"
	"fmt"
)

var errUnrecoverable = errors.New("danube: unrecoverable")

func unrecoverableError(msg string) error {
	return fmt.Errorf("%w: %s", errUnrecoverable, msg)
}

func isUnrecoverable(err error) bool {
	return errors.Is(err, errUnrecoverable)
}

// ErrSchema marks an invalid schema reference or registration. It is never retried.
// Check with errors.Is(err, danube.ErrSchema).
var ErrSchema = errors.New("danube: schema error")

func schemaError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrSchema, fmt.Sprintf(format, args...))
}
