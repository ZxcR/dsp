package runner

import (
	"cmp"
	"encoding/hex"
	"regexp"
	"slices"

	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/pool"
	"dsp-lab/lab/internal/record"
)

var (
	// hexRun finds what may be the number of a user of the market: 32 hex
	// digits. Ids of requests look alike, so each one is looked up.
	hexRun = regexp.MustCompile(`[0-9a-fA-F]{32,}`)
	// exchangeUser is the number of a user at the exchange, sent with every
	// request.
	exchangeUser = regexp.MustCompile(`exch-user-[0-9]+`)
	// eventToken is a token of TZ 6.4: 114 characters of base64url whose first
	// byte is the version 1, so it starts with E to H.
	eventToken = regexp.MustCompile(`(?:^|[^A-Za-z0-9_-])[E-H][A-Za-z0-9_-]{113}(?:$|[^A-Za-z0-9_-])`)
	// linkToken is the parameter of a link, also cut short or escaped.
	linkToken = regexp.MustCompile(`(?:\?|&|\\u0026|&amp;)t=[A-Za-z0-9_-]{20,}`)
)

// searchLogs looks for what I9 of TZ 4 forbids in the logs of the services:
// numbers of users, tokens, addresses and full User-Agents of users. It counts and never keeps what it found.
// The model of the market is built only if a log holds something that may be a
// number of a user.
func searchLogs(logs map[string][]byte, build func() (*market.Model, error), users int) ([]record.Leak, error) {
	// Candidates first: the numbers of all users are made only if there are any.
	candidates := map[string][]string{} // the number of 32 hex digits, where
	for service, text := range logs {
		for _, run := range hexRun.FindAll(text, -1) {
			if len(run) == 32 {
				raw, err := hex.DecodeString(string(run))
				if err == nil {
					id := hex.EncodeToString(raw) // lower case
					candidates[id] = append(candidates[id], service)
				}
			}
		}
	}
	found := map[[2]string]int{}
	if len(candidates) > 0 {
		m, err := build()
		if err != nil {
			return nil, err
		}
		for user := range users {
			id := m.UserID(uint32(user))
			for _, service := range candidates[id] {
				found[[2]string{service, "номер пользователя"}]++
			}
		}
	}
	for service, text := range logs {
		for kind, re := range map[string]*regexp.Regexp{
			"номер пользователя на бирже": exchangeUser, "токен": eventToken, "токен в ссылке": linkToken,
			"IP пользователя": pool.UserAddress, "полный User-Agent": pool.UserAgent,
		} {
			if n := len(re.FindAllIndex(text, -1)); n > 0 {
				found[[2]string{service, kind}] += n
			}
		}
	}
	var out []record.Leak
	for key, n := range found {
		out = append(out, record.Leak{Service: key[0], Kind: key[1], Count: n})
	}
	sortLeaks(out)
	return out, nil
}

func sortLeaks(leaks []record.Leak) {
	slices.SortFunc(leaks, func(a, b record.Leak) int {
		return cmp.Or(cmp.Compare(a.Service, b.Service), cmp.Compare(a.Kind, b.Kind))
	})
}
