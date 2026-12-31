package accuracy

import "fmt"

// Payload returns deterministic binary data that attributes a response to a
// logical client and, when the size permits, to its sequence.
func Payload(clientID int, sequence uint64, size int) []byte {
	payload := make([]byte, size)
	for index := range payload {
		switch {
		case index == 0:
			payload[index] = byte(clientID) // #nosec G115 -- load generators cap clients at 256.
		case index <= 8:
			payload[index] = byte(sequence >> (uint(index-1) * 8))
		default:
			shift := uint(index&7) * 8
			clientShift := uint(index&3) * 8
			payload[index] = byte(sequence>>shift) ^ byte(uint64(clientID+1)>>clientShift) ^ byte(index*31+17) // #nosec G115 -- clientID is a validated nonnegative worker index.
		}
	}
	return payload
}

// Validate checks the complete payload and reports the first differing byte.
func Validate(payload []byte, clientID int, sequence uint64, size int) error {
	if len(payload) != size {
		return fmt.Errorf("payload length %d, want %d", len(payload), size)
	}
	want := Payload(clientID, sequence, size)
	for index, value := range payload {
		if value != want[index] {
			return fmt.Errorf("payload byte %d = %d, want %d for client %d sequence %d", index, value, want[index], clientID, sequence)
		}
	}
	return nil
}
