package arbitro

import (
	"strconv"
	"strings"
)

// workflowNames are the names a workflow gives in the broker. All clients agree
// on them, so that workers in different languages share the work. Streams and
// consumers take no dots, subjects are made of them.
type workflowNames string

// internal is the name of a stream, a group or a consumer.
func (n workflowNames) internal(what string) string { return "_wf_" + string(n) + "_" + what }

// Dead letters and state have a root of their own: two streams must not both
// take one subject.
func (n workflowNames) tasks() string       { return "_wf." + string(n) + ".>" }
func (n workflowNames) deadLetters() string { return "_wfdlq." + string(n) + ".>" }
func (n workflowNames) states() string      { return "_wfstate." + string(n) + ".>" }

func (n workflowNames) task(t workflowTask) string { return "_wf." + string(n) + "." + whatOf(t) }

func (n workflowNames) deadLetter(t workflowTask) string {
	if t.undoes() {
		return "_wfdlq." + string(n) + "." + whatOf(t)
	}
	return "_wfdlq." + string(n) + "." + strconv.Itoa(int(t.step))
}

func whatOf(t workflowTask) string {
	if t.undoes() {
		return "compensate." + strconv.Itoa(int(t.index()))
	}
	return "step." + strconv.Itoa(int(t.step))
}

func (n workflowNames) resume(id string) string  { return "_wf." + string(n) + ".resume." + id }
func (n workflowNames) timeout(id string) string { return "_wf." + string(n) + ".timeout." + id }
func (n workflowNames) cancel(id string) string  { return "_wf." + string(n) + ".cancel." + id }
func (n workflowNames) park(id string) string    { return "_wfstate." + string(n) + ".park." + id }
func (n workflowNames) over(id string) string    { return "_wfstate." + string(n) + ".remove." + id }

// mark tells nothing. Whoever reads it has read all that came before.
func (n workflowNames) mark() string { return "_wfstate." + string(n) + ".mark" }

// parts takes "{root}{name}.{kind}.{rest}" apart.
func (n workflowNames) parts(root, subject string) (kind, rest string, ok bool) {
	rest, ok = strings.CutPrefix(subject, root+string(n)+".")
	if !ok {
		return "", "", false
	}
	return strings.Cut(rest, ".")
}
