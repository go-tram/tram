# 0023: The Go Specs Are the Source of the Component Reference

- **Status:** Accepted
- **Date:** 2026-12-01

## Context

Every component and driver parses its options strictly into a Go struct: the component's `Spec`, and the options struct of its driver. The fields of these structs are what a stream may set. Their documentation lives elsewhere: the field tables of COMPONENTS.md, written by hand. The UI shows the fields next to its YAML editors by parsing those tables (`internal/componentdoc`).

So the fields are described twice, in Go and in Markdown, and nothing keeps the two together: a renamed field, a new default or a changed validation is a Markdown edit someone has to remember. Parsing hand-written Markdown tables to feed the UI is fragile on top of that. The UI would also like a JSON Schema per component, for completion and validation in its editors, which neither source provides.

## Decision

- **The specs in Go are the source**: the doc comment of a field is its description, written for the users of the component. Its `json` tag gives the name. Its `validate` tags give whether it is required (`required`, `required_without`, `required_without_all`), its allowed values (`oneof`) and limits (`min`, `max`). A `default` tag gives its default, as the users read it, e.g. `default:"256"` or `default:"SDK default auth"`
- **`internal/catalog` registers the components**: their kind and type, their `Spec`, and per driver its options struct, which the drivers packages hand out next to their names
- **`go generate` writes the reference**: from the structs and their comments, it writes a JSON Schema and the field rows of every component and driver into `internal/catalog/reference.json`, which the binary embeds, and the field tables of COMPONENTS.md between markers. A test fails when either is out of date, as for the CLI reference
- **The rest of COMPONENTS.md stays hand-written**: what a component is for, its behavior, examples and performance

## Consequences

- A field is described once, next to the code that reads it; a change to it shows up in COMPONENTS.md and the UI with `task generate`
- The doc comments of spec fields are user documentation, reviewed as such; notes for developers go into comments inside the functions, not on the fields
- The UI gets a JSON Schema per component and driver: completion, descriptions on hover and validation in its YAML editors. `internal/componentdoc`, the Markdown parser, is deleted
- Every driver registers its options struct, so a driver without one is an error of the build, and every exported field without a doc comment fails the test
- The tables of COMPONENTS.md change their wording where it was hand-tuned: required-ness and types follow from the tags, so they read the same for every component

## Alternatives

- **Keep the Markdown tables as the source**: the status quo; the fields stay described twice, and the UI keeps parsing Markdown
- **Generate the schemas from Go, keep the tables by hand**: two descriptions of every field to keep in sync, which is what this decision ends
- **A schema language as the source, e.g. CUE, generating the Go structs**: one more language and toolchain for every contributor, for structs that are plain and few
