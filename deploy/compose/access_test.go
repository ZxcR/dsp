package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// checkAccess runs check-access.sh with a dc.sh and a docker that only answer
// what its creation of "lab-seed" needs, on a stand where lab runs image and the
// tree has changed since: any other tag names no image.
func checkAccess(t *testing.T, image string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"check-access.sh", "check-lib.sh"} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, script := range map[string]string{
		"check-storage.sh": "exit 0",
		"dc.sh": `case "$*" in
*"create lab-seed")
	[ "${IMAGE_VERSION-}" = aaa111 ] || { echo "no such image dsp-lab:${IMAGE_VERSION-bbb222-dirty}"; exit 1; }
	echo "IMAGE_VERSION=$IMAGE_VERSION" >"` + dir + `/created" ;;
*"ps -aq "*) echo container ;;
esac`,
		"docker": `case "$*" in
*"{{.Config.Image}}"*) echo "` + image + `" ;;
esac`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", filepath.Join(dir, "check-access.sh"))
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "IMAGE_VERSION=")
	// The other checks fail on these answers, and that is not looked at.
	out, _ := cmd.CombinedOutput()
	created, err := os.ReadFile(filepath.Join(dir, "created"))
	if err != nil {
		return string(out)
	}
	return string(out) + string(created)
}

// "make access" works on the stand as it was started, also after a change of the
// tree, and says why if it cannot make its container.
func TestAccessUsesTheImageOfLab(t *testing.T) {
	out := checkAccess(t, "dsp-lab:aaa111")
	if !strings.Contains(out, "IMAGE_VERSION=aaa111\n") || strings.Contains(out, "FAIL create") {
		t.Errorf("the running image was not taken:\n%s", out)
	}
	for image, want := range map[string]string{
		"dsp-lab:ccc333": "FAIL create lab-seed: no such image",
		"other:aaa111":   "FAIL create lab-seed: the image of lab is 'other:aaa111'",
		"":               "FAIL create lab-seed: the image of lab is ''",
	} {
		if out := checkAccess(t, image); !strings.Contains(out, want) {
			t.Errorf("image %q: want %q:\n%s", image, want, out)
		}
	}
}
