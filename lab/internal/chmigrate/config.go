package chmigrate

import (
	"fmt"
	"net"
	"strings"
)

// The settings of the connection. None has a default.
const (
	AddrSetting     = "DSP_LAB_CLICKHOUSE_ADDR"
	UserSetting     = "DSP_LAB_CLICKHOUSE_USER"
	PasswordSetting = "DSP_LAB_CLICKHOUSE_PASSWORD"
)

// Settings are the names of all connection variables.
var Settings = []string{AddrSetting, UserSetting, PasswordSetting}

// Config is how to reach ClickHouse over the native protocol.
type Config struct {
	Addr     string
	User     string
	Password string
}

// ConfigFrom reads Config from the environment. Errors name variables and never
// quote a value.
func ConfigFrom(environ []string) (Config, error) {
	values := map[string]string{}
	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		values[name] = value
	}
	var unset []string
	for _, name := range Settings {
		if values[name] == "" {
			unset = append(unset, name)
		}
	}
	if len(unset) > 0 {
		return Config{}, fmt.Errorf("settings are not set: %s", strings.Join(unset, ", "))
	}
	if host, port, err := net.SplitHostPort(values[AddrSetting]); err != nil || host == "" || port == "" {
		return Config{}, fmt.Errorf("%s: want host:port", AddrSetting)
	}
	return Config{values[AddrSetting], values[UserSetting], values[PasswordSetting]}, nil
}
