package job

import "testing"

func TestTransitions(t *testing.T) {
	ok := [][2]Status{
		{StatusQueued, StatusRunning}, {StatusRunning, StatusSucceeded},
		{StatusRunning, StatusDead}, {StatusQueued, StatusCancelled}, {StatusDead, StatusQueued},
	}
	for _, c := range ok {
		if !CanTransition(c[0], c[1]) {
			t.Errorf("%s -> %s should be allowed", c[0], c[1])
		}
	}
	bad := [][2]Status{
		{StatusSucceeded, StatusRunning}, {StatusQueued, StatusSucceeded},
		{StatusCancelled, StatusQueued}, {StatusRunning, StatusCancelled},
	}
	for _, c := range bad {
		if CanTransition(c[0], c[1]) {
			t.Errorf("%s -> %s should be rejected", c[0], c[1])
		}
	}
}
