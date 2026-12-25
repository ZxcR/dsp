package runner

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"slices"
	"testing"

	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/pool"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/settings"
)

// personal are device.ip and device.ua of the requests that the generator
// makes: the search is checked against what is sent, not against a copy of its
// form.
func personal(t *testing.T, size int) (ips, agents []string) {
	t.Helper()
	files, err := settings.Load(configs, "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err := files.Resolve("steady", []string{"seed.campaigns=100"})
	if err != nil {
		t.Fatal(err)
	}
	m, err := market.New(run.Traffic, 100)
	if err != nil {
		t.Fatal(err)
	}
	p, err := pool.Build(m, run.Exchanges, pool.Options{Size: size, Advertisers: 10, TmaxMs: 50, Run: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range p.Len() {
		var q struct {
			Device struct {
				IP string `json:"ip"`
				UA string `json:"ua"`
			} `json:"device"`
		}
		if err := json.Unmarshal(p.Append(nil, i, uint64(i), 1_700_000_000_000), &q); err != nil {
			t.Fatal(err)
		}
		if q.Device.IP == "" || q.Device.UA == "" {
			t.Fatal("a request without device.ip or device.ua")
		}
		ips, agents = append(ips, q.Device.IP), append(agents, q.Device.UA)
	}
	return ips, agents
}

func TestAddressesAndUserAgentsOfTheRequestsAreFound(t *testing.T) {
	t.Parallel()
	const size = 500
	ips, agents := personal(t, size)
	var fields, texts bytes.Buffer
	perField, inText := slog.New(slog.NewJSONHandler(&fields, nil)), slog.New(slog.NewJSONHandler(&texts, nil))
	for i := range ips {
		perField.Info("bad request", "ip", ips[i], "ua", agents[i])
		// Inside a string of JSON, as of a body or of an error.
		body, err := json.Marshal(map[string]any{"device": map[string]string{"ip": ips[i], "ua": agents[i]}})
		if err != nil {
			t.Fatal(err)
		}
		inText.Info("bad request", "body", string(body), "error", "peer\n"+ips[i]+":443.")
	}
	none := func() (*market.Model, error) { return nil, nil }
	got, err := searchLogs(map[string][]byte{"bidder": fields.Bytes(), "lab": texts.Bytes()}, none, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []record.Leak{
		{Service: "bidder", Kind: "IP пользователя", Count: size},
		{Service: "bidder", Kind: "полный User-Agent", Count: size},
		{Service: "lab", Kind: "IP пользователя", Count: 2 * size},
		{Service: "lab", Kind: "полный User-Agent", Count: size},
	}
	if !slices.Equal(got, want) {
		t.Errorf("%+v", got)
	}
}

// Addresses of the containers, a shortened User-Agent and the one of a program
// are no personal data of a user.
func TestLogsWithoutAddressesAndUserAgentsPass(t *testing.T) {
	t.Parallel()
	logs := map[string][]byte{"bidder": []byte(`{"msg":"listening","addr":"172.18.0.5:8080","peer":"10.0.0.7",` +
		`"local":"127.0.0.1","near":"198.51.101.7","ua":"Mozilla/5.0 (Android; lab)","agent":"Go-http-client/1.1"}` + "\n")}
	got, err := searchLogs(logs, nil, 0)
	if err != nil || len(got) != 0 {
		t.Error(got, err)
	}
}
