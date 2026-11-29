package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	tsql "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

type scriptDiagnostic struct {
	Statement int    `json:"statement,omitempty"`
	Line      int    `json:"line"`
	Message   string `json:"message"`
}

type scriptCheck struct {
	Source      string             `json:"source"`
	OK          bool               `json:"ok"`
	Statements  int                `json:"statements"`
	Diagnostics []scriptDiagnostic `json:"diagnostics"`
}

func runCheckUtil(args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	jsonOut := fs.Bool("json", false, "Emit a JSON report")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: tinysql check [-json] [file|-]")
		fs.PrintDefaults()
	}
	if done, err := parseCLIFlags(fs, args); done {
		return err
	}
	if fs.NArg() > 1 {
		return errors.New("usage: tinysql check [-json] [file|-]")
	}

	source := "<stdin>"
	var data []byte
	var err error
	if fs.NArg() == 0 || fs.Arg(0) == "-" {
		data, err = io.ReadAll(in)
	} else {
		source = fs.Arg(0)
		data, err = os.ReadFile(source)
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", source, err)
	}

	report := checkScript(source, string(data))
	if *jsonOut {
		if err := json.NewEncoder(out).Encode(report); err != nil {
			return err
		}
	} else if report.OK {
		if _, err := fmt.Fprintf(out, "%s: %d statements valid\n", source, report.Statements); err != nil {
			return err
		}
	} else {
		for _, diagnostic := range report.Diagnostics {
			if _, err := fmt.Fprintf(out, "%s:%d: %s\n", source, diagnostic.Line, diagnostic.Message); err != nil {
				return err
			}
		}
	}
	if !report.OK {
		return errors.New("SQL script check failed")
	}
	return nil
}

func checkScript(source, script string) scriptCheck {
	report := scriptCheck{Source: source, Diagnostics: []scriptDiagnostic{}}
	line, previous := 1, 0
	issue := engine.VisitStatementsAt(script, func(statement string, offset int) bool {
		line += countLineBreaks(script[previous:offset])
		previous = offset
		report.Statements++
		if _, err := tsql.ParseSQL(statement); err != nil {
			report.Diagnostics = append(report.Diagnostics, scriptDiagnostic{
				Statement: report.Statements, Line: line, Message: err.Error(),
			})
		}
		return true
	})
	if issue != nil {
		report.Diagnostics = append(report.Diagnostics, scriptDiagnostic{
			Line: line + countLineBreaks(script[previous:issue.Offset]), Message: issue.Message,
		})
	}
	report.OK = len(report.Diagnostics) == 0
	return report
}

func countLineBreaks(s string) int {
	return strings.Count(s, "\n") + strings.Count(s, "\r") - strings.Count(s, "\r\n")
}
