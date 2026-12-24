package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"

	"go.yaml.in/yaml/v3"
)

const exchangesFile = "exchanges.yaml"

// Exchange is one exchange of configs/exchanges.yaml. All keys are required.
type Exchange struct {
	ID                 uint16 `yaml:"id"`
	Name               string `yaml:"name"` // the last part of POST /openrtb/<name>
	Enabled            bool   `yaml:"enabled"`
	Currency           string `yaml:"currency"`
	DefaultAuctionType int    `yaml:"default_auction_type"` // 1 first price, 2 second price
	SendsBurl          bool   `yaml:"sends_burl"`
	QPSLimit           int    `yaml:"qps_limit"` // 0 means no limit
}

var (
	exchangeName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
	currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)
)

// LoadExchanges reads exchanges.yaml from the folder the settings were read
// from. Profiles and variables do not change it. As with Load, error texts
// never contain values.
func (c *Config) LoadExchanges() ([]Exchange, error) {
	file := filepath.Join(c.dir, exchangesFile)
	exchanges, err := readExchanges(file)
	if err != nil {
		return nil, fmt.Errorf("config file %s: %w", file, err)
	}
	return exchanges, nil
}

func readExchanges(file string) ([]Exchange, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	node, err := parse(data)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, errors.New(`key "exchanges" is not set`)
	}
	var doc struct {
		Exchanges []yaml.Node `yaml:"exchanges"`
	}
	if node.Kind != yaml.MappingNode {
		return nil, errors.New("expected a mapping")
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if name := node.Content[i].Value; name != "exchanges" {
			return nil, fmt.Errorf("unknown key %q", name)
		}
		if i > 0 {
			return nil, errors.New(`duplicate key "exchanges"`)
		}
		if node.Content[i+1].Kind != yaml.SequenceNode {
			return nil, errors.New(`key "exchanges": expected a list`)
		}
	}
	if len(node.Content) == 0 {
		return nil, errors.New(`key "exchanges" is not set`)
	}
	if node.Decode(&doc) != nil {
		return nil, errors.New(`key "exchanges": expected a list`)
	}

	exchanges := make([]Exchange, 0, len(doc.Exchanges))
	ids, names := map[uint16]bool{}, map[string]bool{}
	for i := range doc.Exchanges {
		path := fmt.Sprintf("exchanges[%d]", i)
		e, err := readExchange(&doc.Exchanges[i], path)
		if err != nil {
			return nil, err
		}
		switch {
		case ids[e.ID]:
			return nil, fmt.Errorf("%s.id: used by another exchange", path)
		case names[e.Name]:
			return nil, fmt.Errorf("%s.name: used by another exchange", path)
		}
		ids[e.ID], names[e.Name] = true, true
		exchanges = append(exchanges, e)
	}
	return exchanges, nil
}

func readExchange(node *yaml.Node, path string) (Exchange, error) {
	var e Exchange
	set := map[string]bool{}
	if err := apply(reflect.ValueOf(&e).Elem(), node, path, set); err != nil {
		return e, err
	}
	for _, s := range settings(reflect.ValueOf(&e).Elem()) {
		if key := path + "." + s.key; !set[envName(key)] {
			return e, fmt.Errorf("key %q is not set", key)
		}
	}
	switch {
	case !exchangeName.MatchString(e.Name):
		return e, fmt.Errorf("%s.name: want lower case letters, digits, - and _", path)
	case !currencyCode.MatchString(e.Currency):
		return e, fmt.Errorf("%s.currency: want three capital letters", path)
	case e.DefaultAuctionType != 1 && e.DefaultAuctionType != 2:
		return e, fmt.Errorf("%s.default_auction_type: want 1 or 2", path)
	case e.QPSLimit < 0:
		return e, fmt.Errorf("%s.qps_limit: want 0 or more", path)
	}
	return e, nil
}
