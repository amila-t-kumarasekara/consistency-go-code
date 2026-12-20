package consistency

import (
	"math/rand"
	"testing"
)

// Alice's write is acknowledged, but follower 0 has not caught up.
func TestStaleRead(t *testing.T) {
	c := NewCluster(2)
	alice := NewSession(c, Eventual)
	alice.Write("v1")

	bobEventual := NewSession(c, Eventual)
	if got := bobEventual.Read(0); got.Value != "" {
		t.Fatalf("expected a stale read, got %q", got.Value)
	}

	bobLinear := NewSession(c, Linearizable)
	if got := bobLinear.Read(0); got.Value != "v1" {
		t.Fatalf("linearizable read must see v1, got %q", got.Value)
	}
}

// Alice reads right after her own write.
func TestReadYourWrites(t *testing.T) {
	c := NewCluster(2)

	weak := NewSession(c, Eventual)
	weak.Write("v1")
	if got := weak.Read(0); got.Value != "" {
		t.Fatalf("expected Alice to miss her own write, got %q", got.Value)
	}

	strong := NewSession(c, ReadYourWrites)
	strong.Write("v2")
	if got := strong.Read(0); got.Value != "v2" {
		t.Fatalf("read-your-writes must see v2, got %q", got.Value)
	}
}

// Follower 0 is up to date, follower 1 is lagging.
func TestMonotonicReads(t *testing.T) {
	c := NewCluster(2)
	NewSession(c, Eventual).Write("v1")
	c.Replicate(0)

	weak := NewSession(c, Eventual)
	first, second := weak.Read(0), weak.Read(1)
	if !(first.Value == "v1" && second.Value == "") {
		t.Fatalf("expected time to go backwards, got %q then %q", first.Value, second.Value)
	}

	mono := NewSession(c, MonotonicReads)
	first, second = mono.Read(0), mono.Read(1)
	if second.Version < first.Version {
		t.Fatalf("monotonic reads went backwards: %d then %d", first.Version, second.Version)
	}
}

// Read-your-writes says nothing about other people's writes.
func TestReadYourWritesIsNotLinearizable(t *testing.T) {
	c := NewCluster(2)
	NewSession(c, Eventual).Write("v1")
	bob := NewSession(c, ReadYourWrites)
	if got := bob.Read(0); got.Value != "" {
		t.Fatalf("expected Bob to miss Alice's write, got %q", got.Value)
	}
}

// Random histories: each level must keep its promise on every read.
func TestGuaranteesHoldOnRandomHistories(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for run := 0; run < 1000; run++ {
		c := NewCluster(3)
		ryw := NewSession(c, ReadYourWrites)
		mono := NewSession(c, MonotonicReads)
		lin := NewSession(c, Linearizable)
		other := NewSession(c, Eventual)
		var monoPrev uint64
		for step := 0; step < 40; step++ {
			i := r.Intn(3)
			switch r.Intn(5) {
			case 0:
				other.Write("x")
			case 1:
				ryw.Write("y")
			case 2:
				c.Replicate(i)
			case 3:
				if got := ryw.Read(i); got.Version < ryw.lastWrite {
					t.Fatal("read-your-writes violated")
				}
				got := mono.Read(i)
				if got.Version < monoPrev {
					t.Fatal("monotonic reads violated")
				}
				monoPrev = got.Version
			case 4:
				if got := lin.Read(i); got.Version != c.leader.Version {
					t.Fatal("linearizable read was stale")
				}
			}
		}
	}
}
