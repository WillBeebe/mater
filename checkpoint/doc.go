// Package checkpoint provides a single-key fenced checkpoint store over an
// injected github.com/WillBeebe/pgwire/cas.Store.
//
// The host owns backend construction, configuration, and Close lifecycle.
// This package imports only the Go standard library (without net or
// database/sql), github.com/WillBeebe/mater, and github.com/WillBeebe/pgwire/cas.
// It never opens connections, registers drivers on import, or logs lease tokens.
package checkpoint
