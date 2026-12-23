// Command control serves the campaign API and publishes snapshots.
// At stage 0 it only serves the admin address.
package main

import "dsp-lab/platform/obs"

func main() { obs.Main("control") }
