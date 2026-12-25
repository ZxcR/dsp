package runner

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// programs are the services a variant may change. Kafka and the storages are
// never restarted.
var programs = []string{"bidder", "tracker", "budgeter", "profiler", "analytics", "control", "billing", "trainer", "lab"}

// Variant is what differs from the base: --variant key=value of lab ab.
type Variant struct {
	Sets   []string                     // settings, as --set
	Env    map[string]map[string]string // env.<service>.<NAME>
	Images map[string]string            // image.<service>, a full reference
	Names  []string                     // all of it, as written
}

var envName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// secretName matches variables that may hold a secret: they would be written
// into the record of the run.
var secretName = regexp.MustCompile(`PASSWORD|SECRET|TOKEN|KEY|CREDENTIAL`)

// ParseVariant reads the values of --variant. No error quotes a value.
func ParseVariant(values []string) (Variant, error) {
	v := Variant{Env: map[string]map[string]string{}, Images: map[string]string{}}
	for _, entry := range values {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || key == "" || value == "" {
			return v, fmt.Errorf("--variant %q: want key=value", key)
		}
		kind, rest, _ := strings.Cut(key, ".")
		switch kind {
		case "env":
			service, name, _ := strings.Cut(rest, ".")
			switch {
			case !slices.Contains(programs, service):
				return v, fmt.Errorf("--variant %s: unknown service %q", key, service)
			case !envName.MatchString(name):
				return v, fmt.Errorf("--variant %s: want the name of a variable, like GOGC", key)
			case secretName.MatchString(name):
				return v, fmt.Errorf("--variant %s: a secret cannot be a variant", key)
			case strings.HasPrefix(name, "DSP_LAB_"):
				return v, fmt.Errorf("--variant %s: the variables DSP_LAB_* are set by lab run", key)
			}
			if v.Env[service] == nil {
				v.Env[service] = map[string]string{}
			}
			v.Env[service][name] = value
		case "image":
			if !slices.Contains(programs, rest) {
				return v, fmt.Errorf("--variant %s: unknown service %q", key, rest)
			}
			// A bare word is a tag of the image of the service.
			if !strings.ContainsAny(value, ":/") {
				value = "dsp-" + rest + ":" + value
			}
			v.Images[rest] = value
		default:
			v.Sets = append(v.Sets, entry)
		}
		v.Names = append(v.Names, entry)
	}
	return v, nil
}
