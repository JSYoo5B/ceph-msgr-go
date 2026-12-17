// Package apiinventory checks the public contract across the product module.
// It rejects direct and indirect re-exports of internal identifiers and internal types
// reachable through public APIs. It also checks that exported internal error sentinels
// match public error kinds and preserve their diagnostic messages.
// Product files may neither import internal test helpers nor install daemon hooks.
// Public exports need Go doc comments, and those comments must use syntax
// that go doc renders. Function and type docs start with the declared name.
package apiinventory
