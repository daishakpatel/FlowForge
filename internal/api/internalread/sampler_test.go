package internalread

import "testing"

func TestAuditSampler_FirstReadPerKeyAndInvestigation(t *testing.T) {
	t.Parallel()
	s := NewAuditSampler(4)
	for _, tt := range []struct {
		key, inv string
		want     bool
	}{
		{"k1", "inv_1", true}, {"k1", "inv_1", false}, {"k1", "inv_2", true}, {"k2", "inv_1", true},
		{"k1", "", true}, {"k1", "", false},
		{"k3", "inv_9", true}, // over capacity: the set starts again
		{"k1", "inv_1", true},
	} {
		if got := s.First(tt.key, tt.inv); got != tt.want {
			t.Errorf("First(%q, %q) = %v, want %v", tt.key, tt.inv, got, tt.want)
		}
	}
}

// A pair whose audit write failed is forgotten, so its next read is audited again.
func TestAuditSampler_Forget(t *testing.T) {
	t.Parallel()
	s := NewAuditSampler(4)
	s.First("k1", "inv_1")
	s.Forget("k1", "inv_1")
	if !s.First("k1", "inv_1") {
		t.Error("a forgotten pair is not first again")
	}
}
