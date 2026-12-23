package arbitro

// serviceNames is the name of a service, and how its stream, its consumers and
// its subjects are called. All clients agree on them (service/names.rs).
//
// Methods live under `.m.` and replies under `._re.`, so the group that shares
// the calls never gets a reply: it would hand it to any of its members. Not
// under `._r.`: there every instance of the older clients has a consumer, and
// the broker refuses one for all of them next to those.
type serviceNames string

// Names in the broker take no dots, subjects do.
func (n serviceNames) stream() string     { return "_svc-" + string(n) }
func (n serviceNames) everything() string { return "_svc." + string(n) + ".>" }
func (n serviceNames) workers() string    { return n.stream() + "-worker" }
func (n serviceNames) repliers() string   { return n.stream() + "-reply" }

// methods is what every method starts with.
func (n serviceNames) methods() string { return "_svc." + string(n) + ".m." }

// replies is what every reply starts with.
func (n serviceNames) replies() string { return "_svc." + string(n) + "._re." }
