package main

import _ "embed"

//go:embed drivers/rbd_shared_text.py
var rbdSharedText string

//go:embed drivers/rbd_shared_publish.py
var rbdSharedPublish string

//go:embed drivers/rbd_shared_object_views.py
var rbdSharedObjectViews string

//go:embed drivers/rbd_shared_call.py
var rbdSharedCall string

//go:embed drivers/rbd_shared_errno_of.py
var rbdSharedErrnoOf string

//go:embed drivers/rbd_shared_watchers.py
var rbdSharedWatchers string

//go:embed drivers/rbd_shared_lstr.py
var rbdSharedLstr string

//go:embed drivers/rbd_shared_lockers.py
var rbdSharedLockers string
