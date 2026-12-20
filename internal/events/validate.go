package events

import "fmt"

var validStatuses = map[string]bool{
	"PENDING":      true,
	"PUBLISHED":    true,
	"SENT":         true,
	"ACKNOWLEDGED": true,
	"FAILED":       true,
	"DEAD":         true,
}

// Validate checks that the event is usable.
// Valid JSON is not enough: "{}" is valid JSON but it is not an event.
func (e Event) Validate() error {
	switch {
	case e.CommandID == "":
		return fmt.Errorf("commandId is empty")
	case e.CarID == "":
		return fmt.Errorf("carId is empty")
	case e.Version < 1:
		return fmt.Errorf("version must be at least 1, got %d", e.Version)
	case !validStatuses[e.Status]:
		return fmt.Errorf("unknown status %q", e.Status)
	}
	return nil
}
