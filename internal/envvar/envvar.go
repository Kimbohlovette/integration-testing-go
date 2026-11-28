// Package envvar reads settings from environment variables.
package envvar

import (
	"fmt"
	"os"
)

// Must returns the variable, or panics with a clear message if it's empty.
// Use it only in main().
func Must(name string) string {
	v := os.Getenv(name)
	if v == "" {
		panic(fmt.Sprintf("environment variable %s is not set", name))
	}
	return v
}

// Or returns the variable, or def if it's empty.
func Or(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
