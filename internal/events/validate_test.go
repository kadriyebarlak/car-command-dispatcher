package events

import (
	"encoding/json"
	"testing"
)

func TestValidateAcceptsGoodEvent(t *testing.T) {
	e := Event{EventID: "CMD-1-v2", CommandID: "CMD-1", CarID: "CAR-1", Status: "SENT", Version: 2}
	if err := e.Validate(); err != nil {
		t.Fatalf("good event rejected: %v", err)
	}
}

// These are the real bad messages found in the topic.
// The first two are valid JSON, so json.Unmarshal accepts them.
// Validate must reject them.
func TestValidateRejectsValidJSONThatIsNotAnEvent(t *testing.T) {
	payloads := map[string]string{
		"empty object":     `{}`,
		"empty command id": `{"commandId":"","carId":"CAR-001"}`,
		"no version":       `{"commandId":"CMD-1","carId":"CAR-1","status":"SENT"}`,
		"unknown status":   `{"commandId":"CMD-1","carId":"CAR-1","status":"WEIRD","version":1}`,
	}
	for name, p := range payloads {
		t.Run(name, func(t *testing.T) {
			var e Event
			if err := json.Unmarshal([]byte(p), &e); err != nil {
				t.Fatalf("payload should be valid JSON: %v", err)
			}
			if err := e.Validate(); err == nil {
				t.Errorf("payload %s should be rejected", p)
			}
		})
	}
}
