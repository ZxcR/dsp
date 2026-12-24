// Command bidder answers the bid requests of exchanges.
package main

import (
	"time"

	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/service"
)

func main() { obs.MainWith("bidder", service.Work(time.Now)) }
