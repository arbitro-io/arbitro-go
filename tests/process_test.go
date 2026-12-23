//go:build integration

package tests

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
)

// partOf names what the test is about for the process that it starts itself in.
const partOf = "ARBITRO_TEST_PART_OF"

// inAnotherProcess runs the same test there, with partOf set to name.
func inAnotherProcess(t *testing.T, name string) error {
	again := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
	again.Env = append(os.Environ(), partOf+"="+name)
	if out, err := again.CombinedOutput(); err != nil {
		return fmt.Errorf("%w\n%s", err, out)
	}
	return nil
}
