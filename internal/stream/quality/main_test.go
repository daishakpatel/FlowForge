package quality

import (
	"testing"

	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }
