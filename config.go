package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"time"
)

type config struct {
	queues        map[string]string
	rpcTimeout    time.Duration
	maxConcurrent int
}

var namePattern = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9]*[A-Za-z0-9])?$`)

func loadConfig(r io.Reader) (config, error) {
	var data bytes.Buffer
	validation := json.NewDecoder(io.TeeReader(r, &data))
	if err := checkJSONValue(validation); err != nil {
		return config{}, err
	}
	if validation.Decode(new(any)) != io.EOF {
		return config{}, errors.New("configuration must contain exactly one JSON object")
	}
	raw := struct {
		Queues []struct {
			Alias   string `json:"alias"`
			TaskDef string `json:"taskDef"`
		} `json:"queues"`
		RPCTimeout            string `json:"rpcTimeout"`
		MaxConcurrentRequests int    `json:"maxConcurrentRequests"`
	}{RPCTimeout: "2s", MaxConcurrentRequests: 8}
	decoder := json.NewDecoder(&data)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return config{}, errors.New("invalid JSON configuration: check field names and types")
	}
	timeout, err := time.ParseDuration(raw.RPCTimeout)
	if err != nil || timeout <= 0 || timeout > 30*time.Second {
		return config{}, errors.New("rpcTimeout must be a positive Go duration no greater than 30s")
	}
	if raw.MaxConcurrentRequests < 1 || raw.MaxConcurrentRequests > 1024 {
		return config{}, errors.New("maxConcurrentRequests must be between 1 and 1024")
	}
	if len(raw.Queues) == 0 {
		return config{}, errors.New("at least one queue is required")
	}
	queues := make(map[string]string, len(raw.Queues))
	for _, queue := range raw.Queues {
		if !namePattern.MatchString(queue.Alias) || !namePattern.MatchString(queue.TaskDef) {
			return config{}, errors.New("queue alias and taskDef must be nonempty alphanumeric/hyphen names with alphanumeric ends")
		}
		if _, exists := queues[queue.Alias]; exists {
			return config{}, errors.New("duplicate queue alias")
		}
		queues[queue.Alias] = queue.TaskDef
	}
	return config{queues: queues, rpcTimeout: timeout, maxConcurrent: raw.MaxConcurrentRequests}, nil
}

// encoding/json otherwise silently accepts duplicate fields and null scalars.
func checkJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return errors.New("invalid JSON configuration")
	}
	if token == nil {
		return errors.New("null values are not allowed in configuration")
	}
	delim, compound := token.(json.Delim)
	if !compound {
		return nil
	}
	seen := make(map[string]bool)
	for decoder.More() {
		if delim == '{' {
			key, err := decoder.Token()
			name, ok := key.(string)
			if err != nil || !ok {
				return errors.New("invalid JSON object in configuration")
			}
			if seen[name] {
				return errors.New("duplicate JSON property in configuration")
			}
			seen[name] = true
		}
		if err := checkJSONValue(decoder); err != nil {
			return err
		}
	}
	if _, err := decoder.Token(); err != nil {
		return errors.New("invalid JSON configuration")
	}
	return nil
}
