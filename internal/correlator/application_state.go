package correlator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// ApplicationFamilyRecord retains only normalized family identity and timing,
// never raw application logs. Its map key is the finding's stable fingerprint.
type ApplicationFamilyRecord struct {
	Cluster       string    `json:"cluster"`
	Namespace     string    `json:"namespace"`
	Service       string    `json:"service"`
	FirstSeen     time.Time `json:"first_seen"`
	LastSeen      time.Time `json:"last_seen"`
	AboveSince    time.Time `json:"above_since"`
	BaselineCount float64   `json:"baseline_count,omitempty"`
	Samples       int       `json:"samples,omitempty"`
}

type stateEnvelope struct {
	Version             int                                `json:"version"`
	Records             map[string]StateRecord             `json:"records"`
	ApplicationFamilies map[string]ApplicationFamilyRecord `json:"application_families"`
}

func decodeState(raw []byte) (map[string]StateRecord, map[string]ApplicationFamilyRecord, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, nil, err
	}
	if object == nil {
		return nil, nil, fmt.Errorf("state must be a JSON object")
	}
	var state stateEnvelope
	_, versioned := object["version"]
	_, hasRecords := object["records"]
	_, hasFamilies := object["application_families"]
	if versioned || hasRecords || hasFamilies {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&state); err != nil {
			return nil, nil, err
		}
		if state.Version != 2 {
			return nil, nil, fmt.Errorf("unsupported state version %d", state.Version)
		}
	} else {
		// Legacy flat maps carry last_notified_at and lack active/delivery
		// fields. Accept that historical shape so an upgrade never blocks
		// startup; the next explicit Save writes the versioned envelope.
		legacy := object
		state.Records = make(map[string]StateRecord, len(legacy))
		for fingerprint, rawRecord := range legacy {
			if bytes.Equal(bytes.TrimSpace(rawRecord), []byte("null")) {
				return nil, nil, fmt.Errorf("legacy record %q is null", fingerprint)
			}
			var record StateRecord
			if err := json.Unmarshal(rawRecord, &record); err != nil {
				return nil, nil, fmt.Errorf("legacy record %q: %w", fingerprint, err)
			}
			if record.Fingerprint == "" {
				record.Fingerprint = fingerprint
			}
			state.Records[fingerprint] = record
		}
	}
	if state.Records == nil {
		state.Records = map[string]StateRecord{}
	}
	if state.ApplicationFamilies == nil {
		state.ApplicationFamilies = map[string]ApplicationFamilyRecord{}
	}
	for fingerprint, record := range state.Records {
		if fingerprint == "" || record.Fingerprint != fingerprint {
			return nil, nil, fmt.Errorf("delivery record fingerprint does not match map key %q", fingerprint)
		}
	}
	return state.Records, state.ApplicationFamilies, nil
}
