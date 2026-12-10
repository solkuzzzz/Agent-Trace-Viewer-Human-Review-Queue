package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

type job struct {
	state  domain.JobState
	format string
	raw    []byte
}
type memoryStore struct {
	mu                           sync.Mutex
	jobs                         map[string]job
	saved                        map[string][]domain.ImportedTrace
	stateErr, sourceErr, saveErr error
	afterSource                  func()
	afterConflictState           domain.JobState
	readCalls, saveCalls         int
}

func storeFor(raw string, format string) *memoryStore {
	return &memoryStore{jobs: map[string]job{"j1": {domain.JobStateProcessing, format, []byte(raw)}}, saved: map[string][]domain.ImportedTrace{}}
}
func (s *memoryStore) State(ctx context.Context, id string) (domain.JobState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.stateErr != nil {
		return "", s.stateErr
	}
	j, ok := s.jobs[id]
	if !ok {
		return "", domain.ErrJobNotFound
	}
	return j.state, nil
}
func (s *memoryStore) ImportSource(ctx context.Context, id string) (string, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readCalls++
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if s.sourceErr != nil {
		return "", nil, s.sourceErr
	}
	j, ok := s.jobs[id]
	if !ok {
		return "", nil, domain.ErrJobNotFound
	}
	if s.afterSource != nil {
		s.afterSource()
	}
	return j.format, j.raw, nil
}
func (s *memoryStore) SaveImport(ctx context.Context, id string, items []domain.ImportedTrace) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.saveErr != nil {
		if s.afterConflictState != "" {
			j := s.jobs[id]
			j.state = s.afterConflictState
			s.jobs[id] = j
		}
		return s.saveErr
	}
	j, ok := s.jobs[id]
	if !ok {
		return domain.ErrJobNotFound
	}
	if j.state == domain.JobStateDone {
		return nil
	}
	s.saved[id] = items
	j.state = domain.JobStateDone
	s.jobs[id] = j
	return nil
}

const traceJSON = `{"id":"t1","name":"demo","startTime":0,"endTime":null,"spans":[]}`

func TestProcessorSavesOneAtomicBatchAndSkipsDone(t *testing.T) {
	s := storeFor(traceJSON+"\n"+`{"id":"t2","name":"demo","startTime":0,"endTime":null,"spans":[]}`, "jsonl")
	p := NewProcessor(s)
	if err := p.Process(context.Background(), "j1"); err != nil {
		t.Fatal(err)
	}
	if len(s.saved["j1"]) != 2 || s.saveCalls != 1 {
		t.Fatalf("batch=%v calls=%d", s.saved, s.saveCalls)
	}
	if err := p.Process(context.Background(), "j1"); err != nil {
		t.Fatal(err)
	}
	if s.readCalls != 1 || s.saveCalls != 1 {
		t.Fatalf("done job was reprocessed: reads=%d saves=%d", s.readCalls, s.saveCalls)
	}
}

func TestInvalidJSONLNeverReachesStorage(t *testing.T) {
	s := storeFor(traceJSON+"\n{}", "jsonl")
	err := NewProcessor(s).Process(context.Background(), "j1")
	if !errors.Is(err, domain.ErrInvalidFormat) || s.saveCalls != 0 || len(s.saved) != 0 {
		t.Fatalf("err=%v saves=%d", err, s.saveCalls)
	}
}

func TestProcessorErrorClassification(t *testing.T) {
	transient := errors.New("database unavailable")
	for _, tc := range []struct {
		name      string
		configure func(*memoryStore)
		want      error
		permanent bool
	}{
		{"state unavailable", func(s *memoryStore) { s.stateErr = transient }, transient, false},
		{"source unavailable", func(s *memoryStore) { s.sourceErr = transient }, transient, false},
		{"save unavailable", func(s *memoryStore) { s.saveErr = transient }, transient, false},
		{"missing job", func(s *memoryStore) { delete(s.jobs, "j1") }, domain.ErrJobNotFound, false},
		{"duplicate trace", func(s *memoryStore) { s.saveErr = domain.ErrConflict }, domain.ErrConflict, true},
		{"changed state", func(s *memoryStore) { s.saveErr = domain.ErrConflict; s.afterConflictState = domain.JobStateQueued }, domain.ErrConflict, false},
		{"completed concurrently", func(s *memoryStore) { s.saveErr = domain.ErrConflict; s.afterConflictState = domain.JobStateDone }, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := storeFor(traceJSON, "json")
			tc.configure(s)
			err := NewProcessor(s).Process(context.Background(), "j1")
			if !errors.Is(err, tc.want) || errors.Is(err, domain.ErrInvalidFormat) != tc.permanent {
				t.Fatalf("err=%v expected=%v permanent=%v", err, tc.want, tc.permanent)
			}
		})
	}
}

func TestProcessorDoesNotRunOutsideProcessing(t *testing.T) {
	for _, state := range []domain.JobState{domain.JobStateQueued, domain.JobStateFailed} {
		s := storeFor(traceJSON, "json")
		j := s.jobs["j1"]
		j.state = state
		s.jobs["j1"] = j
		err := NewProcessor(s).Process(context.Background(), "j1")
		if err == nil || errors.Is(err, domain.ErrInvalidFormat) || s.readCalls != 0 || s.saveCalls != 0 {
			t.Fatalf("state=%s err=%v", state, err)
		}
	}
}

func TestProcessorCancellationAfterSourceRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := storeFor(traceJSON, "json")
	s.afterSource = cancel
	err := NewProcessor(s).Process(ctx, "j1")
	if !errors.Is(err, context.Canceled) || s.saveCalls != 0 {
		t.Fatalf("err=%v saves=%d", err, s.saveCalls)
	}
}

func TestProcessorConcurrentJobs(t *testing.T) {
	s := storeFor(traceJSON, "json")
	for i := 1; i < 16; i++ {
		id := fmt.Sprintf("j%d", i+1)
		s.jobs[id] = job{domain.JobStateProcessing, "json", []byte(fmt.Sprintf(`{"id":"t%d","name":"run","startTime":0,"endTime":null,"spans":[]}`, i+1))}
	}
	p := NewProcessor(s)
	var wg sync.WaitGroup
	results := make(chan error, len(s.jobs))
	ids := make([]string, 0, len(s.jobs))
	for id := range s.jobs {
		ids = append(ids, id)
	}
	for _, id := range ids {
		wg.Add(1)
		go func() { defer wg.Done(); results <- p.Process(context.Background(), id) }()
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(s.saved) != 16 {
		t.Fatalf("saved %d jobs", len(s.saved))
	}
}

func TestProcessorExistingFixtures(t *testing.T) {
	for _, name := range []string{"valid", "partial", "broken-links"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", "..", "fixtures", name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			s := storeFor(string(raw), "json")
			if err = NewProcessor(s).Process(context.Background(), "j1"); err != nil {
				t.Fatal(err)
			}
			if len(s.saved["j1"]) != 1 || s.jobs["j1"].state != domain.JobStateDone {
				t.Fatal("fixture was not saved")
			}
		})
	}
}
