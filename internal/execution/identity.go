package execution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Identity preserves the original v1 key encoding for in-flight executions.
func (key Key) Identity() string {
	data, _ := json.Marshal(key)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (key Key) Name() string { return "milos-" + key.Identity()[:48] }
