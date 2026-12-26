package movecmd

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"

	"github.com/zoctl/cli/internal/transfer/objects"
)

// Validate checks the exact move parser plus provider-specific object
// syntax. It opens no workspace, reads no credential and makes no request.
func Validate(args []string, out io.Writer) error {
	f := flag.NewFlagSet("validate", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	file := f.String("move", "", "move file")
	if f.Parse(args) != nil || f.NArg() != 0 || *file == "" {
		return errConfig
	}
	m, err := loadMove(out, *file)
	if err != nil {
		return err
	}
	for i, d := range m.Datasets {
		if d.Kind == "objects" {
			for _, spec := range []string{d.From, d.To} {
				if _, err := objects.Open(spec, "SOURCE", func(n string) string {
					if strings.HasSuffix(n, "SERVICE_ACCOUNT_KEY") || strings.HasSuffix(n, "CLIENT_SECRET") {
						return ""
					}
					return "offline"
				}, &http.Client{}); err != nil {
					fmt.Fprintf(out, "Dataset %d has an invalid bucket address.\n", i+1)
					return errConfig
				}
			}
		}
		reverse := "unsupported"
		if d.Kind == "objects" {
			reverse = "supported, old objects are retained"
		}
		if d.Kind == "postgres" && d.BackEnv != "" {
			reverse = "configured, requires Postgres 16 or later on both sides"
		}
		fmt.Fprintf(out, "Dataset %d  %s  reverse sync %s\n", i+1, d.Kind, reverse)
	}
	if m.HasData() && !m.Reversible() {
		fmt.Fprintln(out, "Reverse sync is unavailable for this whole move.")
	}
	if m.ID == "" {
		fmt.Fprintln(out, "No move ID. Console reporting is unavailable.")
	}
	if m.Cutover == nil {
		fmt.Fprintln(out, "No DNS cutover configured.")
	} else if m.Cutover.Health == "" {
		fmt.Fprintln(out, "No target health check configured.")
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		fmt.Fprintln(out, "Sync and DNS changes require Linux or macOS.")
	}
	fmt.Fprintln(out, "Move file valid offline. Credentials, data and cloud availability remain unchecked.")
	return nil
}
