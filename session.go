package consistency

// Level is the guarantee a client session asks for.
type Level int

const (
	Eventual       Level = iota // any replica, no promises
	ReadYourWrites              // never older than my last write
	MonotonicReads              // never older than my last read
	Linearizable                // always the latest acknowledged write
)

// Session is one client's view of the cluster. It remembers
// the versions it has written and read, like a session token.
type Session struct {
	c         *Cluster
	level     Level
	lastWrite uint64
	lastRead  uint64
}

func NewSession(c *Cluster, level Level) *Session {
	return &Session{c: c, level: level}
}

func (s *Session) Write(v string) {
	s.lastWrite = s.c.Write(v)
}

// Read asks follower i for the value, as if a load balancer
// picked it. If that follower is too stale for the session's
// guarantee, the read falls back to the leader.
func (s *Session) Read(i int) Versioned {
	got := s.c.followers[i]

	var floor uint64 // oldest version this session may see
	switch s.level {
	case ReadYourWrites:
		floor = s.lastWrite
	case MonotonicReads:
		floor = s.lastRead
	case Linearizable:
		floor = s.c.leader.Version
	}
	if got.Version < floor {
		got = s.c.leader
	}

	if got.Version > s.lastRead {
		s.lastRead = got.Version
	}
	return got
}
