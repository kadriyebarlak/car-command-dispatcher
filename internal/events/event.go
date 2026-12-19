package events

import "time"

// Event is one state change of one command.
// Version is increasing per command (1, 2, 3...). The sink uses it to
// ignore duplicates and old events.
type Event struct {
	EventID    string    `json:"eventId"`
	CommandID  string    `json:"commandId"`
	CarID      string    `json:"carId"`
	Type       string    `json:"type"`
	Status     string    `json:"status"`
	Version    int64     `json:"version"`
	Attempt    int       `json:"attempt"`
	OccurredAt time.Time `json:"occurredAt"`
}
