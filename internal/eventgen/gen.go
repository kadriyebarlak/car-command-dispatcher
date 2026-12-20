// Package eventgen builds command lifecycle events for demos and tests.
// It can also damage the stream on purpose (duplicates, late events, bad messages).
package eventgen

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/domain"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

var commandTypes = []domain.CommandType{
	domain.CommandStartClimate,
	domain.CommandStopClimate,
	domain.CommandStartCharging,
}

// Generate returns a clean stream: every command has its full lifecycle, in order.
// The same seed always gives the same events. The prefix is added to all ids
// (tests use it to keep their data apart from real data).
func Generate(prefix string, cars, commands int, seed int64) []events.Event {
	r := rand.New(rand.NewSource(seed))
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var out []events.Event
	tick := 0

	pending, published, sent := domain.CommandStatusPending, domain.CommandStatusPublished, domain.CommandStatusSent
	acked, failed, dead := domain.CommandStatusAcknowledged, domain.CommandStatusFailed, domain.CommandStatusDead

	for i := 1; i <= commands; i++ {
		commandID := fmt.Sprintf("%sCMD-%05d", prefix, i)
		carID := fmt.Sprintf("%sCAR-%03d", prefix, r.Intn(cars)+1)
		cmdType := commandTypes[r.Intn(len(commandTypes))]

		var path []domain.CommandStatus
		switch p := r.Float64(); {
		case p < 0.80: // happy path
			path = []domain.CommandStatus{pending, published, sent, acked}
		case p < 0.95: // one retry, then ok
			path = []domain.CommandStatus{pending, published, sent, failed, sent, acked}
		default: // retries exhausted
			path = []domain.CommandStatus{pending, published, sent, failed, sent, failed, sent, failed, dead}
		}

		attempt := 0
		for v, status := range path {
			if status == sent {
				attempt++
			}
			tick++
			out = append(out, events.Event{
				EventID:    fmt.Sprintf("%s-v%d", commandID, v+1),
				CommandID:  commandID,
				CarID:      carID,
				Type:       string(cmdType),
				Status:     string(status),
				Version:    int64(v + 1),
				Attempt:    attempt,
				OccurredAt: base.Add(time.Duration(tick) * time.Second),
			})
		}
	}
	return out
}

// Duplicate inserts copies of random events at random positions
// (simulates a message that Kafka delivers more than once).
func Duplicate(evs []events.Event, rate float64, seed int64) []events.Event {
	if len(evs) == 0 || rate <= 0 {
		return evs
	}
	r := rand.New(rand.NewSource(seed))
	out := make([]events.Event, len(evs))
	copy(out, evs)
	n := int(float64(len(evs)) * rate)
	for k := 0; k < n; k++ {
		e := evs[r.Intn(len(evs))]
		pos := r.Intn(len(out) + 1)
		out = append(out, events.Event{})
		copy(out[pos+1:], out[pos:])
		out[pos] = e
	}
	return out
}

// Reorder delays some events: an event is swapped with one that is up to
// maxShift places later (simulates late or re-published events).
func Reorder(evs []events.Event, rate float64, maxShift int, seed int64) []events.Event {
	out := make([]events.Event, len(evs))
	copy(out, evs)
	if rate <= 0 || maxShift < 1 {
		return out
	}
	r := rand.New(rand.NewSource(seed))
	for i := range out {
		if r.Float64() >= rate {
			continue
		}
		j := i + 1 + r.Intn(maxShift)
		if j >= len(out) {
			j = len(out) - 1
		}
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// PoisonPayloads returns messages the sink must refuse to process.
func PoisonPayloads() [][]byte {
	return [][]byte{
		[]byte("this is not json"),
		[]byte(`{}`),
		[]byte(`{"commandId":"","carId":"CAR-001"}`),
		[]byte(`{"commandId":"CMD-X","carId":`),
	}
}

// Latest returns the expected final state: the highest-version event of each command.
// Tests use it as the "right answer".
func Latest(evs []events.Event) map[string]events.Event {
	m := make(map[string]events.Event)
	for _, e := range evs {
		if cur, ok := m[e.CommandID]; !ok || e.Version > cur.Version {
			m[e.CommandID] = e
		}
	}
	return m
}
