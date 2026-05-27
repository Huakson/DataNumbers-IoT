package stream

import "testing"

func TestAllowForTenant(t *testing.T) {
	cases := []struct {
		name string
		conn string
		msg  string
		want bool
	}{
		{"same tenant", "t1", "t1", true},
		{"different tenant", "t1", "t2", false},
		{"empty msg with auth conn", "t1", "", false},
		{"empty conn means unauthenticated mode", "", "t1", true},
		{"empty both", "", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := allowForTenant(c.conn, c.msg); got != c.want {
				t.Fatalf("want %v got %v", c.want, got)
			}
		})
	}
}

func TestTenantOrAll(t *testing.T) {
	if tenantOrAll("") != "ALL" {
		t.Fatal("empty -> ALL")
	}
	if tenantOrAll("t1") != "t1" {
		t.Fatal("t1 passthrough")
	}
}

func TestSplitAndTrim(t *testing.T) {
	got := splitAndTrim("a, b ,, c ")
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("unexpected: %#v", got)
	}
	if splitAndTrim("") != nil {
		t.Fatal("empty input must yield nil")
	}
}
