package client

// coreAccessor holds a func(*T) *Core, and ownerAccessor the
// func(*T) (*Core, *O) it was made from, for the owner type T and options
// type O that SetAccessor installed.
var coreAccessor, ownerAccessor any

// SetAccessor installs the function that returns the core and the resolved
// options of an owner of type *T. The package that defines the owner installs
// it from its package initialization, before any other package can hold an
// owner; it is not for concurrent use.
func SetAccessor[T, O any](get func(*T) (*Core, *O)) {
	coreAccessor = func(owner *T) *Core {
		c, _ := get(owner)
		return c
	}
	ownerAccessor = get
}

// Of returns the core of owner for packages of this module. Being internal,
// it is unreachable from other modules. It panics when no accessor for *T is
// installed.
func Of[T any](owner *T) *Core {
	get, ok := coreAccessor.(func(*T) *Core)
	if !ok {
		panic("client: no core accessor for this owner type")
	}
	return get(owner)
}

// OptionsOf returns the resolved options of owner, which the packages of
// this module that keep lower connection kinds read; they must not modify
// them. It panics when no accessor for *T and *O is installed.
func OptionsOf[T, O any](owner *T) *O {
	get, ok := ownerAccessor.(func(*T) (*Core, *O))
	if !ok {
		panic("client: no options accessor for this owner type")
	}
	_, options := get(owner)
	return options
}
