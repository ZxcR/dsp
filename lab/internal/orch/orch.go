// Package orch is how lab run handles the services of the stand (TZ 7.3).
package orch

import (
	"context"
	"time"
)

// Container is a running container of a service.
type Container struct {
	Service string `json:"service"`
	ID      string `json:"id"`
	Image   string `json:"image"`    // the reference it was started with
	ImageID string `json:"image_id"` // what the reference was then
	Started string `json:"started"`
	Restart int    `json:"restarts"`
}

// Service is what a restart changes of one service.
type Service struct {
	Name  string            `json:"name"`
	Image string            `json:"image"` // "" leaves the one of the settings
	Env   map[string]string `json:"env,omitempty"`
}

// Orchestrator restarts services and tells about them. Kafka and the storages
// are never restarted: the caller names programs only.
type Orchestrator interface {
	// Containers are the running ones of the stand.
	Containers(ctx context.Context) ([]Container, error)
	// Restart makes the named services anew with their replacements and returns
	// when they are ready. A service without replacements is as configured.
	Restart(ctx context.Context, services []Service) error
	// RunOnce runs a one-off service to its end; args follow the name of the
	// image.
	RunOnce(ctx context.Context, service Service, args []string) error
	// Logs are what the service wrote since the moment.
	Logs(ctx context.Context, service string, since time.Time) ([]byte, error)
}
