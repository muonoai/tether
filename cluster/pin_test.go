package cluster

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func nodeIDs(nodes []Node) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n.ID)
	}

	return out
}

func TestHome(t *testing.T) {
	a := Node{ID: "a", Tenants: []string{"big"}}
	b := Node{ID: "b", Tenants: []string{"big", "huge"}}
	c := Node{ID: "c"}
	d := Node{ID: "d"}
	e := Node{ID: "e", Tenants: []string{"huge"}}

	tests := []struct {
		name   string
		nodes  []Node
		tenant string
		want   []string
	}{
		{"pinned tenant on its set", []Node{a, b, c, d}, "big", []string{"a", "b"}},
		{"a node in two sets", []Node{a, b, c, e}, "huge", []string{"b", "e"}},
		{"other tenants on the open nodes", []Node{a, b, c, d}, "small", []string{"c", "d"}},
		{"rest of the set when one is down", []Node{b, c, d}, "big", []string{"b"}},
		{"whole cell when the set is down", []Node{c, d, e}, "big", []string{"c", "d"}},
		{"whole cell when every node is reserved", []Node{a, b, e}, "small", []string{"a", "b", "e"}},
		{"no pins anywhere", []Node{c, d}, "big", []string{"c", "d"}},
		{"no nodes", nil, "big", nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Home(tt.nodes, tt.tenant)
			if !slices.Equal(nodeIDs(got), tt.want) && (len(got) != 0 || len(tt.want) != 0) {
				t.Fatalf("Home = %v, want %v", nodeIDs(got), tt.want)
			}

			for _, id := range []string{"a", "b", "c", "d", "e"} {
				if IsHome(tt.nodes, tt.tenant, id) != slices.Contains(tt.want, id) {
					t.Fatalf("IsHome(%s) disagrees with Home %v", id, tt.want)
				}
			}
		})
	}

	if AnyReserved([]Node{c, d}) || !AnyReserved([]Node{c, a}) || AnyReserved(nil) {
		t.Fatal("AnyReserved is wrong")
	}
}

func TestPick(t *testing.T) {
	home := []Node{{ID: "a", Addr: "a:1"}, {ID: "b", Addr: "b:1"}, {ID: "c", Addr: "c:1"}, {ID: "d"}}

	if _, ok := Pick([]Node{{ID: "x"}, {ID: "self", Addr: "self:1"}}, "self", "c1"); ok {
		t.Fatal("picked a node with no address, or itself")
	}

	counts := make(map[string]int)

	for i := range 3000 {
		client := fmt.Sprintf("client-%d", i)

		n, ok := Pick(home, "self", client)
		if !ok || n.Addr == "" {
			t.Fatalf("Pick(%s) = %+v, %v", client, n, ok)
		}

		again, _ := Pick(slices.Clone(home), "self", client)
		if again.ID != n.ID {
			t.Fatalf("Pick(%s) went to %s, then %s", client, n.ID, again.ID)
		}

		reversed := slices.Clone(home)
		slices.Reverse(reversed)

		if r, _ := Pick(reversed, "self", client); r.ID != n.ID {
			t.Fatalf("Pick(%s) depends on the order of home", client)
		}

		// Taking b out moves only b's clients.
		without, _ := Pick([]Node{home[0], home[2], home[3]}, "self", client)
		if n.ID != "b" && without.ID != n.ID {
			t.Fatalf("Pick(%s) moved from %s to %s when b left", client, n.ID, without.ID)
		}

		// The node picking is never picked.
		if s, _ := Pick(home, n.ID, client); s.ID == n.ID {
			t.Fatalf("Pick(%s) picked the picking node", client)
		}

		counts[n.ID]++
	}

	for _, id := range []string{"a", "b", "c"} {
		if counts[id] < 800 || counts[id] > 1200 {
			t.Fatalf("uneven spread: %v", counts)
		}
	}
}

// A node's pinned tenants and address reach its peers in its heartbeat, and a
// node that dies leaves Nodes.
func TestMembersNodesCarryPins(t *testing.T) {
	cell := startMemberCell(t)

	pinned := &memberNode{cfg: memberConfig("n1", cell.urls[0]), ev: &memberEvents{}}
	pinned.cfg.PinnedTenants = []string{"ttnt_big"}
	pinned.cfg.Advertise = "n1.example:8883"

	c, err := Connect(tctx(t, 20*time.Second), pinned.cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(c.Close)

	pinned.conn = c
	pinned.m = pinned.newMembers()

	if err := pinned.m.Start(tctx(t, 10*time.Second)); err != nil {
		t.Fatal(err)
	}

	stopped := false

	t.Cleanup(func() {
		if !stopped {
			pinned.m.Stop()
		}
	})

	open := cell.nodeOn(t, "n2", 1)

	eventually(t, 5*time.Second, "n2 to see n1", liveIs(open.m, "n1", "n2"))

	want := []Node{
		{ID: "n1", Addr: "n1.example:8883", Tenants: []string{"ttnt_big"}},
		{ID: "n2", Self: true},
	}

	got := open.m.Nodes()
	if len(got) != 2 || got[0].ID != want[0].ID || got[0].Addr != want[0].Addr || !slices.Equal(got[0].Tenants, want[0].Tenants) ||
		got[0].Self || got[1].ID != "n2" || !got[1].Self || got[1].Reserved() || got[1].Addr != "" {
		t.Fatalf("n2's Nodes = %+v, want %+v", got, want)
	}

	self := pinned.m.Nodes()[0]
	if !self.Self || self.Addr != "n1.example:8883" || !slices.Equal(self.Tenants, []string{"ttnt_big"}) {
		t.Fatalf("n1's own row = %+v", self)
	}

	if ids := nodeIDs(Home(got, "ttnt_big")); !slices.Equal(ids, []string{"n1"}) {
		t.Fatalf("ttnt_big's home = %v", ids)
	}

	pinned.m.Stop()

	stopped = true

	eventually(t, 2*testDeadAfter, "n2 to declare n1 dead", liveIs(open.m, "n2"))

	if ids := nodeIDs(Home(open.m.Nodes(), "ttnt_big")); !slices.Equal(ids, []string{"n2"}) {
		t.Fatalf("ttnt_big's home with its set gone = %v", ids)
	}
}
