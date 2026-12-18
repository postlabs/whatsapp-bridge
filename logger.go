package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// stderrLogger writes whatsmeow logs to stderr. Required: stdout is
// the JSON RPC wire — any byte on it that isn't a response or event
// corrupts the protocol. Mirrors waLog.Stdout's shape but redirects.
type stderrLogger struct {
	mod string
	min int
}

var levels = map[string]int{"DEBUG": -1, "INFO": 0, "WARN": 1, "ERROR": 2, "": -2}

func newStderrLogger(module, minLevel string) waLog.Logger {
	return &stderrLogger{mod: module, min: levels[strings.ToUpper(minLevel)]}
}

func (s *stderrLogger) outputf(level, msg string, args ...any) {
	if levels[level] < s.min {
		return
	}
	fmt.Fprintf(os.Stderr, "%s [%s %s] %s\n",
		time.Now().Format("15:04:05.000"), s.mod, level, fmt.Sprintf(msg, args...))
}

func (s *stderrLogger) Errorf(msg string, args ...any) { s.outputf("ERROR", msg, args...) }
func (s *stderrLogger) Warnf(msg string, args ...any)  { s.outputf("WARN", msg, args...) }
func (s *stderrLogger) Infof(msg string, args ...any)  { s.outputf("INFO", msg, args...) }
func (s *stderrLogger) Debugf(msg string, args ...any) { s.outputf("DEBUG", msg, args...) }
func (s *stderrLogger) Sub(mod string) waLog.Logger {
	return &stderrLogger{mod: s.mod + "/" + mod, min: s.min}
}
