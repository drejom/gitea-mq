package poller_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/Mic92/gitea-mq/internal/testutil"
)

const priorityLabel = "priority"

type priorityFixture struct {
	deps    *poller.Deps
	mock    *forge.MockForge
	svc     *queue.Service
	ctx     context.Context
	repoID  int64
	labels  map[int64][]string
	failGet map[int64]bool
	noAuto  map[int64]bool // automerge cancelled
	started []string       // head SHAs passed to CreateMergeBranch
}

// setupPriorityTest enqueues automerge PRs 1..n on main in FIFO order. GetPR
// serves current labels from labels and fails for PRs listed in failGet.
func setupPriorityTest(t *testing.T, label string, n int64) *priorityFixture {
	t.Helper()
	svc, ctx, repoID := testutil.TestQueueService(t)
	f := &priorityFixture{
		mock: &forge.MockForge{}, svc: svc, ctx: ctx, repoID: repoID,
		labels: map[int64][]string{}, failGet: map[int64]bool{}, noAuto: map[int64]bool{},
	}
	pr := func(number int64) forge.PR {
		return forge.PR{
			Number: number, State: "open", HeadSHA: shaFor(number), BaseBranch: "main",
			AutoMergeEnabled: !f.noAuto[number], Labels: f.labels[number],
		}
	}
	f.mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
		var out []forge.PR
		for i := int64(1); i <= n; i++ {
			out = append(out, pr(i))
		}
		return out, nil
	}
	f.mock.GetPRFn = func(_ context.Context, _, _ string, number int64) (*forge.PR, error) {
		if f.failGet[number] {
			return nil, errors.New("labels unavailable")
		}
		p := pr(number)
		return &p, nil
	}
	f.mock.CancelAutoMergeFn = func(_ context.Context, _, _ string, number int64) error {
		f.noAuto[number] = true
		return nil
	}
	f.mock.CreateMergeBranchFn = func(_ context.Context, _, _, _, headSHA, _ string) (string, bool, error) {
		f.started = append(f.started, headSHA)
		return "merge-" + headSHA, false, nil
	}
	for i := int64(1); i <= n; i++ {
		if _, err := svc.Enqueue(ctx, repoID, i, shaFor(i), "main"); err != nil {
			t.Fatal(err)
		}
	}
	f.deps = &poller.Deps{
		Forge: f.mock, Queue: svc, RepoID: repoID, Owner: "org", Repo: "app",
		PriorityLabel: label,
	}
	return f
}

func shaFor(number int64) string { return "sha" + string(rune('0'+number)) }

func (f *priorityFixture) poll(t *testing.T) {
	t.Helper()
	if _, err := poller.PollOnce(f.ctx, f.deps); err != nil {
		t.Fatal(err)
	}
}

func (f *priorityFixture) assertTesting(t *testing.T, want int64) {
	t.Helper()
	if len(f.started) != 1 || f.started[0] != shaFor(want) {
		t.Fatalf("started = %v, want exactly PR #%d", f.started, want)
	}
	head, err := f.svc.Head(f.ctx, f.repoID, "main")
	if err != nil || head == nil {
		t.Fatalf("head = %v, err = %v", head, err)
	}
	if head.PrNumber != want || head.State != pg.EntryStateTesting {
		t.Fatalf("head = #%d (%s), want #%d testing", head.PrNumber, head.State, want)
	}
}

func TestPriority_UnsetKeepsFIFO(t *testing.T) {
	f := setupPriorityTest(t, "", 3)
	f.labels[2] = []string{priorityLabel}

	f.poll(t)

	f.assertTesting(t, 1)
}

func TestPriority_LabelledPRTestsFirst_FIFOWithinClass(t *testing.T) {
	f := setupPriorityTest(t, priorityLabel, 4)
	f.labels[2] = []string{"Priority"} // forge label match is case-insensitive
	f.labels[3] = []string{priorityLabel}

	f.poll(t)

	f.assertTesting(t, 2)
	for _, pr := range []int64{1, 3, 4} {
		if e, _ := f.svc.GetEntry(f.ctx, f.repoID, pr); e == nil || e.State != pg.EntryStateQueued {
			t.Fatalf("PR #%d = %+v, want queued", pr, e)
		}
	}
}

func TestPriority_NeverPreemptsInFlightCandidate(t *testing.T) {
	f := setupPriorityTest(t, priorityLabel, 3)

	f.poll(t)
	f.assertTesting(t, 1)

	// A label applied while #1 is testing waits for it to finish.
	f.labels[3] = []string{priorityLabel}
	f.poll(t)

	f.assertTesting(t, 1)
}

func TestPriority_SelectedCandidateStaysHeadOverOlderQueued(t *testing.T) {
	f := setupPriorityTest(t, priorityLabel, 3)
	f.labels[3] = []string{priorityLabel}

	f.poll(t)
	f.assertTesting(t, 3)

	// Older queued #1 must not start while promoted #3 is in flight.
	f.poll(t)

	f.assertTesting(t, 3)
}

func TestPriority_LabelReadFailureFallsBackToFIFO(t *testing.T) {
	f := setupPriorityTest(t, priorityLabel, 3)
	f.failGet[2] = true
	f.labels[3] = []string{priorityLabel}

	f.poll(t)

	f.assertTesting(t, 1)
}

// A promoted candidate that fails or times out is removed itself; the older
// queued entries it jumped stay queued and the next poll starts the oldest.
func TestPriority_FailedCandidateRemovedOlderQueuedStarts(t *testing.T) {
	for name, remove := range map[string]func(context.Context, *monitor.Deps, *pg.QueueEntry) error{
		"failure": func(ctx context.Context, d *monitor.Deps, e *pg.QueueEntry) error {
			return monitor.HandleFailure(ctx, d, e, "ci/build", "")
		},
		"timeout": monitor.HandleTimeout,
	} {
		t.Run(name, func(t *testing.T) {
			f := setupPriorityTest(t, priorityLabel, 3)
			f.labels[3] = []string{priorityLabel}

			f.poll(t)
			f.assertTesting(t, 3)

			entry, _ := f.svc.GetEntry(f.ctx, f.repoID, 3)
			mdeps := &monitor.Deps{Forge: f.mock, Queue: f.svc, Owner: "org", Repo: "app", RepoID: f.repoID}
			if err := remove(f.ctx, mdeps, entry); err != nil {
				t.Fatal(err)
			}

			if e, _ := f.svc.GetEntry(f.ctx, f.repoID, 3); e != nil {
				t.Fatalf("failed PR #3 still in queue: %+v", e)
			}
			for _, pr := range []int64{1, 2} {
				if e, _ := f.svc.GetEntry(f.ctx, f.repoID, pr); e == nil || e.State != pg.EntryStateQueued {
					t.Fatalf("PR #%d = %+v, want queued", pr, e)
				}
			}

			f.started = nil
			f.poll(t)
			f.assertTesting(t, 1)
		})
	}
}
