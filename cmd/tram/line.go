// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"text/tabwriter"

	"github.com/pmezard/go-difflib/difflib"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-tram/tram/internal/adapters/api"
	"github.com/go-tram/tram/internal/adapters/configsync"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testrun"
	v1 "github.com/go-tram/tram/pkg/gen/go/tram/v1"
)

// errApplyWouldFail is what diff returns for a line that applying would
// not build; diff writes the reason.
var errApplyWouldFail = errors.New("applying would fail")

// errWriteInKubernetes refuses changes to pods in Kubernetes: their lines
// come from Line resources or a file sync, which would undo the change, and
// a change through the API reaches one pod only.
var errWriteInKubernetes = errors.New("lines of pods in Kubernetes come from Line resources or the file sync, " +
	"not from the API: change those, e.g. with kubectl apply")

// diffContext is the number of unchanged lines around a change in a diff.
const diffContext = 3

func newLineCmd(plugin bool) *cobra.Command {
	var target targetFlags
	cmd := &cobra.Command{
		Use:   "line",
		Short: "List, get, apply, diff and delete the lines of a running instance",
		Long: `List, get, apply, diff and delete the lines of a TRAM server through its
admin API. Line files are the files of the file sync and tram test: a bare
line object or {"line": {...}}; tram line get writes one.

In Kubernetes, with --kube, --depot or --selector, they read from one of
the pods, which all run the same lines; apply and delete are refused
there, since the lines come from Line resources. The line of a Line
resource is its name, in the namespace of -n or the kubeconfig, or
<namespace>.<name>.`,
	}
	addTargetFlags(cmd, &target, plugin)
	cmd.AddCommand(
		newLineListCmd(&target),
		newLineGetCmd(&target),
		newLineApplyCmd(&target),
		newLineDiffCmd(&target),
		newLineDeleteCmd(&target),
	)
	return cmd
}

// withLines calls fn with a client of the LineService of one instance of
// the target. write refuses a target in Kubernetes.
func withLines(
	cmd *cobra.Command,
	target *targetFlags,
	write bool,
	fn func(context.Context, v1.LineServiceClient) error,
) error {
	t, err := resolveFor(cmd, target, write)
	if err != nil {
		return err
	}
	return connectLines(cmd, t, "", fn)
}

// resolveFor resolves the target of a command; write refuses a target in
// Kubernetes.
func resolveFor(cmd *cobra.Command, target *targetFlags, write bool) (target, error) {
	t, err := target.resolve()
	if err != nil {
		return t, err
	}
	if write && t.kube != nil {
		return t, errWriteInKubernetes
	}
	cmd.SilenceUsage = true
	return t, nil
}

// connectLines calls fn with a client of the LineService of one
// instance of t; line is the line the call is about, empty if none.
func connectLines(
	cmd *cobra.Command,
	t target,
	line string,
	fn func(context.Context, v1.LineServiceClient) error,
) error {
	c, err := t.connect(cmd.Context(), line, cmd.ErrOrStderr())
	if err != nil {
		return err
	}
	in, closeConn, err := c.one(cmd.Context())
	if err != nil {
		return err
	}
	defer closeConn()
	return fn(cmd.Context(), v1.NewLineServiceClient(in.conn))
}

// forLineFiles calls fn for every line file of paths, with a client of
// an instance that runs its line. The errors of the files are joined.
func forLineFiles(
	cmd *cobra.Command,
	target *targetFlags,
	write bool,
	paths []string,
	fn func(context.Context, v1.LineServiceClient, string) error,
) error {
	t, err := resolveFor(cmd, target, write)
	if err != nil {
		return err
	}
	files, err := lineFiles(paths)
	if err != nil {
		return err
	}
	var errs []error
	for _, file := range files {
		spec, loadErr := testrun.LoadLine(file)
		if loadErr == nil {
			loadErr = connectLines(cmd, t, spec.Name, func(ctx context.Context, client v1.LineServiceClient) error {
				return fn(ctx, client, file)
			})
		}
		if loadErr != nil {
			errs = append(errs, fmt.Errorf("%s: %w", file, loadErr))
		}
	}
	return errors.Join(errs...)
}

// lineError makes the status of a call readable.
func lineError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if st.Code() == codes.Unavailable {
		return fmt.Errorf("admin API not available: %s", st.Message())
	}
	return errors.New(st.Message())
}

func newLineListCmd(target *targetFlags) *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the lines",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if output != outputText && output != outputJSON {
				return fmt.Errorf("invalid --output %q: use %s or %s", output, outputText, outputJSON)
			}
			return withLines(cmd, target, false, func(ctx context.Context, client v1.LineServiceClient) error {
				resp, err := client.ListLines(ctx, &v1.ListLinesRequest{})
				if err != nil {
					return lineError(err)
				}
				if output == outputJSON {
					files := make([]*configsync.Line, 0, len(resp.GetLines()))
					for _, s := range resp.GetLines() {
						files = append(files, lineFile(api.LineFromPB(s)))
					}
					return writeIndented(cmd.OutOrStdout(), files)
				}
				return writeLineTable(cmd.OutOrStdout(), resp.GetLines())
			})
		},
	}
	cmd.Flags().
		StringVarP(&output, "output", "o", outputText, "Output: text, or json with the lines as in line files")
	return cmd
}

func writeLineTable(out io.Writer, lines []*v1.Line) error {
	w := tabwriter.NewWriter(out, 0, 0, tablePadding, ' ', 0)
	_, _ = fmt.Fprintln(w, "NAME\tSOURCE\tSTAGES\tSINKS\tSUSPENDED")
	for _, s := range lines {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%t\n", s.GetName(), s.GetSource().GetType(),
			len(s.GetStages()), len(s.GetSinks()), s.GetSuspended())
	}
	return w.Flush()
}

func newLineGetCmd(target *targetFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "get <name>",
		Short: "Write a line as a line file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			t, err := resolveFor(cmd, target, false)
			if err != nil {
				return err
			}
			name, err := t.lineName(args[0])
			if err != nil {
				return err
			}
			return connectLines(
				cmd,
				t,
				name,
				func(ctx context.Context, client v1.LineServiceClient) error {
					resp, getErr := client.GetLine(ctx, &v1.GetLineRequest{Name: name})
					if getErr != nil {
						return lineError(getErr)
					}
					return writeIndented(cmd.OutOrStdout(), lineFile(api.LineFromPB(resp.GetLine())))
				},
			)
		},
	}
}

func newLineDeleteCmd(target *targetFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "delete <name>...",
		Short: "Delete lines",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withLines(cmd, target, true, func(ctx context.Context, client v1.LineServiceClient) error {
				var errs []error
				for _, name := range args {
					if _, err := client.DeleteLine(ctx, &v1.DeleteLineRequest{Name: name}); err != nil {
						errs = append(errs, fmt.Errorf("%s: %w", name, lineError(err)))
						continue
					}
					_, _ = fmt.Fprintf(cmd.OutOrStdout(), "deleted %s\n", name)
				}
				return errors.Join(errs...)
			})
		},
	}
}

type applyOptions struct {
	files  []string
	dryRun bool
}

func newLineApplyCmd(target *targetFlags) *cobra.Command {
	var opts applyOptions
	cmd := &cobra.Command{
		Use:   "apply -f <file or directory>...",
		Short: "Create or update lines from line files",
		Long: `Create or update the lines of line files. Every file is planned first:
an unchanged line is left alone, and the output says whether the line
was created, had its changed stages and sinks replaced below its running source, or
was rebuilt. --dry-run only shows the plan. A directory is read like the
file sync reads it, its *.json files.`,
		Example: `  tram line apply -f config/
  tram line apply -f line.json --dry-run`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return forLineFiles(cmd, target, !opts.dryRun, opts.files,
				func(ctx context.Context, client v1.LineServiceClient, file string) error {
					line, err := applyFile(ctx, client, file, opts.dryRun)
					if err != nil {
						return err
					}
					_, _ = fmt.Fprintln(cmd.OutOrStdout(), line)
					return nil
				})
		},
	}
	cmd.Flags().StringSliceVarP(&opts.files, "filename", "f", nil, "Line files or directories of them")
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "Only show what applying would do")
	_ = cmd.MarkFlagRequired("filename")
	return cmd
}

// applyFile applies the line of file, or only plans it, and describes what
// happened.
func applyFile(ctx context.Context, client v1.LineServiceClient, file string, dryRun bool) (string, error) {
	spec, err := testrun.LoadLine(file)
	if err != nil {
		return "", err
	}
	line := api.LineToPB(spec)
	planned, err := client.PutLine(ctx, &v1.PutLineRequest{Line: line, DryRun: true})
	if err != nil {
		return "", lineError(err)
	}
	exists := true
	if _, err = client.GetLine(ctx, &v1.GetLineRequest{Name: spec.Name}); status.Code(err) == codes.NotFound {
		exists = false
	} else if err != nil {
		return "", lineError(err)
	}
	what := describePlan(planned.GetPlan(), exists)
	if dryRun {
		return fmt.Sprintf("%s: would be %s", spec.Name, what), nil
	}
	if planned.GetPlan().GetAction() == v1.LinePlanAction_LINE_PLAN_ACTION_NOOP {
		return spec.Name + ": unchanged", nil
	}
	if _, err = client.PutLine(ctx, &v1.PutLineRequest{Line: line}); err != nil {
		return "", lineError(err)
	}
	return fmt.Sprintf("%s: %s", spec.Name, what), nil
}

func describePlan(plan *v1.LinePlan, exists bool) string {
	var what string
	switch {
	case !exists:
		what = "created"
	case plan.GetAction() == v1.LinePlanAction_LINE_PLAN_ACTION_NOOP:
		return "unchanged"
	case plan.GetAction() == v1.LinePlanAction_LINE_PLAN_ACTION_HOT_SWAP:
		what = "updated, changed stages and sinks replaced"
	case plan.GetSourceReplaced():
		what = "rebuilt with a new source"
	default:
		what = "rebuilt"
	}
	return what
}

func newLineDiffCmd(target *targetFlags) *cobra.Command {
	var files []string
	cmd := &cobra.Command{
		Use:   "diff -f <file or directory>...",
		Short: "Show how line files differ from the running lines",
		Long: `Show how the lines of line files differ from the running ones, as a
unified diff of their line files, and what applying them would do.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// diff plans with a dry run, which changes nothing, so it is
			// allowed in Kubernetes too.
			return forLineFiles(cmd, target, false, files,
				func(ctx context.Context, client v1.LineServiceClient, file string) error {
					return diffFile(ctx, cmd.OutOrStdout(), client, file)
				})
		},
	}
	cmd.Flags().StringSliceVarP(&files, "filename", "f", nil, "Line files or directories of them")
	_ = cmd.MarkFlagRequired("filename")
	return cmd
}

func diffFile(ctx context.Context, out io.Writer, client v1.LineServiceClient, file string) error {
	spec, err := testrun.LoadLine(file)
	if err != nil {
		return err
	}
	running := ""
	exists := true
	resp, err := client.GetLine(ctx, &v1.GetLineRequest{Name: spec.Name})
	switch {
	case status.Code(err) == codes.NotFound:
		exists = false
	case err != nil:
		return lineError(err)
	default:
		if running, err = indented(lineFile(api.LineFromPB(resp.GetLine()))); err != nil {
			return err
		}
	}
	// The file goes the same way as the running line, so only real
	// differences show.
	wanted, err := indented(lineFile(api.LineFromPB(api.LineToPB(spec))))
	if err != nil {
		return err
	}
	if exists && running == wanted {
		_, _ = fmt.Fprintf(out, "%s: unchanged\n", spec.Name)
		return nil
	}
	diff, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        difflib.SplitLines(running),
		B:        difflib.SplitLines(wanted),
		FromFile: "running/" + spec.Name,
		ToFile:   file,
		Context:  diffContext,
	})
	if err != nil {
		return err
	}
	// The dry run builds what applying would build: a line that cannot
	// be built still shows its diff, with the reason applying would fail.
	planned, err := client.PutLine(ctx, &v1.PutLineRequest{Line: api.LineToPB(spec), DryRun: true})
	if status.Code(err) == codes.InvalidArgument {
		_, _ = fmt.Fprintf(out, "%s: applying would fail:\n%s\n%s",
			spec.Name, indent(status.Convert(err).Message()), diff)
		return errApplyWouldFail
	}
	if err != nil {
		return lineError(err)
	}
	_, _ = fmt.Fprintf(out, "%s: would be %s\n%s", spec.Name, describePlan(planned.GetPlan(), exists), diff)
	return nil
}

// lineFile is spec as in a line file, with empty specs written as {}.
func lineFile(spec domain.LineSpec) *configsync.Line {
	file := configsync.LineFromDomain(spec)
	file.Line.Source.Spec = orEmpty(file.Line.Source.Spec)
	for i := range file.Line.Stages {
		file.Line.Stages[i].Spec = orEmpty(file.Line.Stages[i].Spec)
	}
	for i := range file.Line.Sinks {
		file.Line.Sinks[i].Spec = orEmpty(file.Line.Sinks[i].Spec)
	}
	return file
}

func orEmpty(spec map[string]any) map[string]any {
	if spec == nil {
		return map[string]any{}
	}
	return maps.Clone(spec)
}

func indented(value any) (string, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return "", err
	}
	return string(data) + "\n", nil
}

func writeIndented(out io.Writer, value any) error {
	text, err := indented(value)
	if err != nil {
		return err
	}
	_, err = io.WriteString(out, text)
	return err
}
