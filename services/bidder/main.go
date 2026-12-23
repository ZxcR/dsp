// Command bidder answers the bid requests of exchanges.
// At stage 0 it only serves the admin address.
package main

import "dsp-lab/platform/obs"

func main() { obs.Main("bidder") }
