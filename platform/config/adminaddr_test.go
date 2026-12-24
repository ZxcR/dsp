package config

import (
	"strings"
	"testing"
)

func TestAdminAddr(t *testing.T) {
	const fallback = ":1"
	for _, program := range []string{
		"lab", "bidder", "tracker", "budgeter", "profiler", "analytics", "control", "billing", "trainer",
	} {
		t.Run(program, func(t *testing.T) {
			env := []string{"DSP_CONFIG_DIR=" + write(t, map[string]string{
				"default.yaml": without(t, "bidder.admin_addr"),
				"p.yaml":       `bidder: {admin_addr: ":1"}`,
			}), "DSP_PROFILE=p"}
			cfg, err := Load(env)
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.AdminAddr(program); got != fallback {
				t.Errorf("without its own address: %q, want %q", got, fallback)
			}

			// The own address comes from the program's section and from no other.
			const own = ":2"
			cfg, err = Load(append(env, "DSP_"+strings.ToUpper(program)+"_ADMIN_ADDR="+own))
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.AdminAddr(program); got != own {
				t.Errorf("own address: %q, want %q", got, own)
			}
			other := "tracker"
			if program == other {
				other = "billing"
			}
			// For bidder the own address is also the fallback of the others.
			want := fallback
			if program == "bidder" {
				want = own
			}
			if got := cfg.AdminAddr(other); got != want {
				t.Errorf("%s got %q, want %q", other, got, want)
			}
		})
	}
}
