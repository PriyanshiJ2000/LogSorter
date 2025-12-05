package domain

import "time"

type Log struct {
	ID        string
	Timestamp time.Time
	Seq       int
	Message   string
	Level     Level
	Logger    string
	Tags      []string
	Data      map[string]interface{}
}

type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
)
