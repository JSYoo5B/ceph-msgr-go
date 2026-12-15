// Package apiinventory checks the public contract across the product module.
// It rejects direct re-exports of internal identifiers and internal types
// reachable through public APIs. It also checks that internal error sentinels
// match public error kinds and preserve their diagnostic messages.
package apiinventory
