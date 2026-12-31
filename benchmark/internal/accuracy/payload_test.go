package accuracy

import "testing"

func TestValidateRejectsCrossClientAndSequencePayloads(t *testing.T) {
	const size = 64
	payload := Payload(3, 41, size)
	if err := Validate(payload, 3, 41, size); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if err := Validate(payload, 4, 41, size); err == nil {
		t.Fatal("Validate() accepted another client's payload")
	}
	if err := Validate(payload, 3, 42, size); err == nil {
		t.Fatal("Validate() accepted another sequence's payload")
	}
}

func TestOneBytePayloadAttributesClient(t *testing.T) {
	for clientID := range 16 {
		payload := Payload(clientID, uint64(clientID+1), 1)
		for otherClient := range 16 {
			if otherClient == clientID {
				continue
			}
			if err := Validate(payload, otherClient, uint64(otherClient+1), 1); err == nil {
				t.Fatalf("one-byte payload for client %d also validated as client %d", clientID, otherClient)
			}
		}
	}
}
