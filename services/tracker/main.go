// Command tracker receives win, billing, impression, click and conversion events.
// At stage 0 it only serves the admin address.
package main

import "dsp-lab/platform/obs"

func main() { obs.Main("tracker") }
