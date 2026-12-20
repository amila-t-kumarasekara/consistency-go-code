package consistency

// Versioned is a value plus the version of the write that produced it.
type Versioned struct {
	Value   string
	Version uint64
}

// Cluster is one leader and some followers. Writes go to the
// leader. Followers only catch up when Replicate is called,
// which lets us control replication lag by hand.
type Cluster struct {
	leader    Versioned
	followers []Versioned
}

func NewCluster(followers int) *Cluster {
	return &Cluster{followers: make([]Versioned, followers)}
}

// Write stores v on the leader and returns its version.
func (c *Cluster) Write(v string) uint64 {
	c.leader = Versioned{Value: v, Version: c.leader.Version + 1}
	return c.leader.Version
}

// Replicate copies the leader's state to follower i.
func (c *Cluster) Replicate(i int) {
	c.followers[i] = c.leader
}
