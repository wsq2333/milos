package execution

import "testing"

func TestV1ExecutionIdentity(t *testing.T) {
	// Golden values from the pre-refactor Pod identity algorithm.
	key := Key{WorkflowUID: "workflow-uid", NodeID: "train", Attempt: 2, DispatchGeneration: 3}
	if got := key.Identity(); got != "630b3076fe2245afd5c6f79b7da79e020e92015e7a68f73d8b0cb99c675ecb6d" {
		t.Fatalf("identity changed: %s", got)
	}
	if got := key.Name(); got != "milos-630b3076fe2245afd5c6f79b7da79e020e92015e7a68f73d" {
		t.Fatalf("reserved name changed: %s", got)
	}
}

func TestResultAckConfirmsOnlyBoundTerminalResult(t *testing.T) {
	key := Key{WorkflowUID: "run", NodeID: "train"}
	h := Handle{Primary: ResourceRef{APIVersion: "batch/v1", Kind: "Job", Name: "job", UID: "uid"}}
	ack := ResultAck{Key: key, Primary: h.Primary, Phase: "Succeeded"}
	for _, phase := range []string{"Succeeded", "Failed"} {
		ack.Phase = phase
		if !ack.Confirms(key, h) {
			t.Fatalf("rejected matching %s acknowledgement", phase)
		}
	}
	for name, change := range map[string]func(*ResultAck){
		"attempt":    func(a *ResultAck) { a.Key.Attempt++ },
		"dispatch":   func(a *ResultAck) { a.Key.DispatchGeneration++ },
		"apiVersion": func(a *ResultAck) { a.Primary.APIVersion = "batch/v2" },
		"kind":       func(a *ResultAck) { a.Primary.Kind = "Pod" },
		"name":       func(a *ResultAck) { a.Primary.Name = "other" },
		"uid":        func(a *ResultAck) { a.Primary.UID = "other" },
		"phase":      func(a *ResultAck) { a.Phase = "Running" },
	} {
		other := ack
		change(&other)
		if other.Confirms(key, h) {
			t.Errorf("accepted mismatched %s", name)
		}
	}
	h.Primary.UID = ""
	ack.Primary = h.Primary
	if ack.Confirms(key, h) {
		t.Fatal("accepted an unbound primary")
	}
}
