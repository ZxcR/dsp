// Command budgeter hands out budget leases and accounts spend.
// At stage 0 it only serves the admin address.
package main

import "dsp-lab/platform/obs"

func main() { obs.Main("budgeter") }
