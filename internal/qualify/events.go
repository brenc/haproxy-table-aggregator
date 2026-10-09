package qualify

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

// event is one test2json record.
type event struct {
	Time    time.Time `json:"Time"`
	Action  string    `json:"Action"`
	Package string    `json:"Package"`
	Test    string    `json:"Test"`
	Elapsed float64   `json:"Elapsed"`
	Output  string    `json:"Output"`
}

// Test outcomes. A test that started and never reported an end (the
// binary timed out, crashed, or was killed) is Incomplete; one that
// never started is Missing.
const (
	StatusPass       = "pass"
	StatusFail       = "fail"
	StatusSkip       = "skip"
	StatusIncomplete = "incomplete"
	StatusMissing    = "missing"
)

// maxOutputLines bounds the output kept per test for the report.
const maxOutputLines = 60

// testResult is one test's (or subtest's) outcome in a test2json stream.
type testResult struct {
	Name    string
	Status  string
	Elapsed float64
	Output  []string // the last maxOutputLines lines
	dropped int
}

// packageResult is a test2json stream's outcome.
type packageResult struct {
	// Action is the package's final action ("pass", "fail", "skip"), or
	// "" when the stream ended without one.
	Action   string
	Elapsed  float64
	TimedOut bool
	// Tests holds every test and subtest by full name, in start order.
	Tests map[string]*testResult
	Order []string
	// Output is the package-level output (not attributed to a test),
	// last maxOutputLines lines.
	Output []string
}

// parseEvents reads a test2json stream. Lines that are not JSON (the
// stream can be cut mid-line when a binary is killed) are kept as
// package output.
func parseEvents(r io.Reader) (*packageResult, error) {
	pr := &packageResult{Tests: map[string]*testResult{}}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	for sc.Scan() {
		line := sc.Bytes()
		var ev event
		if err := json.Unmarshal(line, &ev); err != nil {
			pr.Output = keepLast(pr.Output, string(line), nil)
			continue
		}
		pr.apply(ev)
	}
	if err := sc.Err(); err != nil {
		return pr, fmt.Errorf("test2json stream: %w", err)
	}
	for _, name := range pr.Order {
		if t := pr.Tests[name]; t.Status == "" {
			t.Status = StatusIncomplete
		}
	}
	return pr, nil
}

func (pr *packageResult) apply(ev event) {
	if ev.Action == "output" && strings.Contains(ev.Output, "panic: test timed out after") {
		pr.TimedOut = true
	}
	if ev.Test == "" {
		switch ev.Action {
		case "output":
			pr.Output = keepLast(pr.Output, strings.TrimRight(ev.Output, "\n"), nil)
		case "pass", "fail", "skip":
			pr.Action, pr.Elapsed = ev.Action, ev.Elapsed
		}
		return
	}
	t := pr.Tests[ev.Test]
	if t == nil {
		t = &testResult{Name: ev.Test}
		pr.Tests[ev.Test] = t
		pr.Order = append(pr.Order, ev.Test)
	}
	switch ev.Action {
	case "output":
		t.Output = keepLast(t.Output, strings.TrimRight(ev.Output, "\n"), &t.dropped)
	case "pass":
		t.Status, t.Elapsed = StatusPass, ev.Elapsed
	case "fail":
		t.Status, t.Elapsed = StatusFail, ev.Elapsed
	case "skip":
		t.Status, t.Elapsed = StatusSkip, ev.Elapsed
	}
}

func keepLast(lines []string, line string, dropped *int) []string {
	lines = append(lines, line)
	if len(lines) > maxOutputLines {
		if dropped != nil {
			*dropped += len(lines) - maxOutputLines
		}
		lines = lines[len(lines)-maxOutputLines:]
	}
	return lines
}

// tree returns the results of test and its subtests, test first.
func (pr *packageResult) tree(test string) []*testResult {
	var out []*testResult
	for _, name := range pr.Order {
		if name == test || strings.HasPrefix(name, test+"/") {
			out = append(out, pr.Tests[name])
		}
	}
	return out
}
