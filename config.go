package main

import (
	"errors"
	"io"
	"regexp"
	"time"

	"go.yaml.in/yaml/v4"
)

type config struct {
	queues        map[string]string
	rpcTimeout    time.Duration
	maxConcurrent int
}

var namePattern = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9]*[A-Za-z0-9])?$`)

func loadConfig(r io.Reader) (config, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return config{}, errors.New("could not read configuration")
	}
	raw := struct {
		Queues []*struct {
			Alias   any `yaml:"alias"`
			TaskDef any `yaml:"taskDef"`
		} `yaml:"queues"`
		RPCTimeout            any `yaml:"rpcTimeout"`
		MaxConcurrentRequests any `yaml:"maxConcurrentRequests"`
	}{RPCTimeout: "2s", MaxConcurrentRequests: 8}
	if err := yaml.Load(data, &raw, yaml.WithKnownFields()); err != nil {
		return config{}, errors.New("invalid YAML configuration: expected one mapping with known, unique fields")
	}
	// Check the decoded scalar types instead of accepting YAML coercions.
	timeoutText, _ := raw.RPCTimeout.(string)
	timeout, err := time.ParseDuration(timeoutText)
	if err != nil || timeout <= 0 || timeout > 30*time.Second {
		return config{}, errors.New("rpcTimeout must be a positive Go duration no greater than 30s")
	}
	maxConcurrent, ok := raw.MaxConcurrentRequests.(int)
	if !ok || maxConcurrent < 1 || maxConcurrent > 1024 {
		return config{}, errors.New("maxConcurrentRequests must be between 1 and 1024")
	}
	if len(raw.Queues) == 0 {
		return config{}, errors.New("at least one queue is required")
	}
	queues := make(map[string]string, len(raw.Queues))
	for _, queue := range raw.Queues {
		if queue == nil {
			return config{}, errors.New("queue entries cannot be null")
		}
		alias, _ := queue.Alias.(string)
		taskDef, _ := queue.TaskDef.(string)
		if !namePattern.MatchString(alias) || !namePattern.MatchString(taskDef) {
			return config{}, errors.New("queue alias and taskDef must be nonempty alphanumeric/hyphen names with alphanumeric ends")
		}
		if _, exists := queues[alias]; exists {
			return config{}, errors.New("duplicate queue alias")
		}
		queues[alias] = taskDef
	}
	return config{queues: queues, rpcTimeout: timeout, maxConcurrent: maxConcurrent}, nil
}
