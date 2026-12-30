// Package logs gives every s8k component its own logger, so that
// `kubectl logs -n kube-system` can pretend they are separate programs.
package logs

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

const keep = 2000

// Logger writes to stderr and remembers its last few lines.
type Logger struct {
	name string

	mu    sync.Mutex
	lines []Line
	subs  map[chan Line]struct{}
}

// Line is one remembered log line.
type Line struct {
	At   time.Time
	Text string
}

var (
	mu  sync.Mutex
	all           = map[string]*Logger{}
	out io.Writer = os.Stderr
)

// For returns the logger of a component, creating it on first use.
func For(name string) *Logger {
	mu.Lock()
	defer mu.Unlock()
	l := all[name]
	if l == nil {
		l = &Logger{name: name, subs: map[chan Line]struct{}{}}
		all[name] = l
	}
	return l
}

// Lookup returns an existing logger.
func Lookup(name string) (*Logger, bool) {
	mu.Lock()
	defer mu.Unlock()
	l, ok := all[name]
	return l, ok
}

// SetOutput redirects the combined output of every component.
func SetOutput(w io.Writer) {
	mu.Lock()
	defer mu.Unlock()
	out = w
}

// Printf logs one line.
func (l *Logger) Printf(format string, args ...any) {
	line := Line{At: time.Now(), Text: strings.TrimRight(fmt.Sprintf(format, args...), "\n")}
	l.mu.Lock()
	l.lines = append(l.lines, line)
	if len(l.lines) > keep {
		l.lines = append([]Line(nil), l.lines[len(l.lines)-keep:]...)
	}
	for ch := range l.subs {
		select {
		case ch <- line:
		default: // a slow reader misses lines; so does everyone, eventually
		}
	}
	l.mu.Unlock()
	mu.Lock()
	fmt.Fprintf(out, "%s %-10s %s\n", line.At.Format("15:04:05.000"), l.name, line.Text)
	mu.Unlock()
}

// Follow returns the remembered lines and a channel of subsequent ones.
// Call the returned function to unsubscribe.
func (l *Logger) Follow() ([]Line, <-chan Line, func()) {
	ch := make(chan Line, 256)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.subs[ch] = struct{}{}
	return append([]Line(nil), l.lines...), ch, func() {
		l.mu.Lock()
		delete(l.subs, ch)
		l.mu.Unlock()
	}
}
