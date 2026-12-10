package client

// accessor returns the core of an owner. It holds a func(*T) *Core for the
// owner type T that SetAccessor installed.
var accessor any

// SetAccessor installs the function that returns the core of an owner of
// type *T. cephmsgr installs it for *cephmsgr.Client from its package
// initialization, before any other package can hold a client; it is not
// for concurrent use.
func SetAccessor[T any](get func(*T) *Core) { accessor = get }

// Of returns the core of owner, a *cephmsgr.Client, for packages of this
// module. Being internal, it is unreachable from other modules. It panics
// when no accessor for *T is installed.
func Of[T any](owner *T) *Core {
	get, ok := accessor.(func(*T) *Core)
	if !ok {
		panic("client: no core accessor for this owner type")
	}
	return get(owner)
}
