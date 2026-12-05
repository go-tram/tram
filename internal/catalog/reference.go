// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package catalog

//go:generate go run ./gen ../..

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/invopop/jsonschema"
	orderedmap "github.com/pb33f/ordered-map/v2"
)

// module is the import path of the repository, the base of the Go comments.
const module = "github.com/go-tram/tram"

// Field is a row of a field table: a field of a spec, as COMPONENTS.md and
// the UI show it.
type Field struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Required    string `json:"required,omitempty"`
	Default     string `json:"default,omitempty"`
	Description string `json:"description"`
}

// Table is a titled field table; the first of a component has no title.
type Table struct {
	Title  string  `json:"title,omitempty"`
	Fields []Field `json:"fields"`
}

// Reference documents a component: its own fields, the options of each of
// its drivers, the tables of COMPONENTS.md and a JSON Schema of its spec.
type Reference struct {
	Kind         string             `json:"kind"`
	Type         string             `json:"type"`
	Fields       []Field            `json:"fields,omitempty"`
	DriverFields map[string][]Field `json:"driverFields,omitempty"`
	Tables       []Table            `json:"tables,omitempty"`
	Schema       json.RawMessage    `json:"schema"`
}

//go:embed reference.json
var referenceJSON []byte

// References returns the reference of every component, as `go generate`
// wrote it from the Go specs and their comments.
func References() ([]Reference, error) {
	var refs []Reference
	if err := json.Unmarshal(referenceJSON, &refs); err != nil {
		return nil, fmt.Errorf("the component reference: %w", err)
	}
	return refs, nil
}

// Build documents every component from the Go specs and their comments. It
// reads the source below internal/adapters, so it runs in the root of the
// repository, and fails for every field without a doc comment.
func Build() ([]Reference, error) {
	r := &jsonschema.Reflector{
		DoNotReference:             true,
		ExpandedStruct:             true,
		RequiredFromJSONSchemaTags: true,
	}
	if err := r.AddGoComments(module, "internal/adapters"); err != nil {
		return nil, fmt.Errorf("read the comments of the specs: %w", err)
	}
	comments := r.CommentMap

	b := &builder{reflector: r, comments: comments}
	var refs []Reference
	for _, c := range Components() {
		ref, err := b.reference(c)
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	if len(b.undocumented) > 0 {
		slices.Sort(b.undocumented)
		return nil, fmt.Errorf("fields without a doc comment: %s", strings.Join(slices.Compact(b.undocumented), ", "))
	}
	return refs, nil
}

type builder struct {
	reflector    *jsonschema.Reflector
	comments     map[string]string
	undocumented []string
}

func (b *builder) reference(c Component) (Reference, error) {
	ref := Reference{Kind: string(c.Kind), Type: c.Type}
	specType := reflect.TypeOf(c.Spec)
	ref.Fields = b.fields(specType)
	drivers := c.Drivers()
	for _, name := range drivers {
		ref.Fields = append(ref.Fields, Field{
			Name: name, Type: "object", Required: "With `driver: " + name + "`",
			Description: "Options of the `" + name + "` driver, see below",
		})
	}
	ref.Tables = append(ref.Tables, Table{Fields: ref.Fields})
	ref.Tables = append(ref.Tables, b.nestedTables(specType)...)
	for _, name := range drivers {
		t := reflect.TypeOf(c.DriverSpecs[name])
		fields := b.fields(t)
		if len(fields) == 0 {
			continue
		}
		if ref.DriverFields == nil {
			ref.DriverFields = map[string][]Field{}
		}
		ref.DriverFields[name] = fields
		ref.Tables = append(ref.Tables, Table{Title: "Options of the `" + name + "` driver", Fields: fields})
		ref.Tables = append(ref.Tables, b.nestedTables(t)...)
	}

	schema, err := b.schema(c)
	if err != nil {
		return Reference{}, err
	}
	ref.Schema = schema
	return ref, nil
}

// field is a struct field with its JSON name, also of embedded structs.
type field struct {
	reflect.StructField

	owner reflect.Type
	name  string
}

func fieldsOf(t reflect.Type) []field {
	t = indirect(t)
	if t.Kind() != reflect.Struct {
		return nil
	}
	var out []field
	for f := range t.Fields() {
		if f.Anonymous && indirect(f.Type).Kind() == reflect.Struct {
			out = append(out, fieldsOf(f.Type)...)
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !f.IsExported() || name == "-" || name == "" {
			continue
		}
		out = append(out, field{StructField: f, owner: t, name: name})
	}
	return out
}

func (b *builder) fields(t reflect.Type) []Field {
	fs := fieldsOf(t)
	names := map[string]string{}
	for _, f := range fs {
		names[f.Name] = f.name
	}
	out := make([]Field, 0, len(fs))
	for _, f := range fs {
		out = append(out, Field{
			Name:        f.name,
			Type:        typeName(f.Type),
			Required:    required(f, names),
			Default:     f.Tag.Get("default"),
			Description: b.description(f),
		})
	}
	return out
}

func (b *builder) description(f field) string {
	key := f.owner.PkgPath() + "." + f.owner.Name() + "." + f.Name
	text := strings.Join(strings.Fields(b.comments[key]), " ")
	if text == "" {
		b.undocumented = append(b.undocumented, key)
	}
	return strings.TrimSuffix(text, ".")
}

// nestedTables documents the struct types of the fields of t, once per
// type, e.g. the options of a Kafka connection's tls.
func (b *builder) nestedTables(t reflect.Type) []Table {
	var tables []Table
	byType := map[reflect.Type][]string{}
	var order []reflect.Type
	for _, f := range fieldsOf(t) {
		nested := indirect(f.Type)
		if nested.Kind() == reflect.Slice {
			nested = indirect(nested.Elem())
		}
		if nested.Kind() != reflect.Struct {
			continue
		}
		if _, ok := byType[nested]; !ok {
			order = append(order, nested)
		}
		byType[nested] = append(byType[nested], "`"+f.name+"`")
	}
	for _, nested := range order {
		names := byType[nested]
		title := "Fields of " + names[0]
		if len(names) > 1 {
			title = "Fields of each of " + strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
		}
		tables = append(tables, Table{Title: title, Fields: b.fields(nested)})
		tables = append(tables, b.nestedTables(nested)...)
	}
	return tables
}

func indirect(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

func typeName(t reflect.Type) string {
	t = indirect(t)
	k := t.Kind()
	switch {
	case k == reflect.String:
		return "string"
	case k == reflect.Bool:
		return "bool"
	case isInt(k):
		return "int"
	case isNumber(k):
		return "number"
	case k == reflect.Slice || k == reflect.Array:
		elem := indirect(t.Elem())
		if elem.Kind() == reflect.Struct {
			return "[]" + strings.ToLower(elem.Name()[:1]) + elem.Name()[1:]
		}
		return "[]" + typeName(elem)
	case k == reflect.Map:
		return "map of " + typeName(t.Elem())
	default:
		return "object"
	}
}

// validateRules are the rules of a field's validate tag by name.
func validateRules(f reflect.StructField) map[string]string {
	rules := map[string]string{}
	for rule := range strings.SplitSeq(f.Tag.Get("validate"), ",") {
		name, arg, _ := strings.Cut(rule, "=")
		if name != "" {
			rules[name] = arg
		}
	}
	return rules
}

// required reads the required-ness of a field from its validate tag; names
// maps the Go names of the struct's fields to their JSON names.
func required(f field, names map[string]string) string {
	rules := validateRules(f.StructField)
	jsonNames := func(goNames string) []string {
		out := []string{"`" + f.name + "`"}
		for n := range strings.FieldsSeq(goNames) {
			out = append(out, "`"+names[n]+"`")
		}
		return out
	}
	switch {
	case hasRule(rules, ruleRequired):
		return "Yes"
	case hasRule(rules, ruleRequiredWithoutAll):
		return "One of " + strings.Join(jsonNames(rules[ruleRequiredWithoutAll]), ", ")
	case hasRule(rules, ruleRequiredWithout):
		return "One of " + strings.Join(jsonNames(rules[ruleRequiredWithout]), ", ")
	case hasRule(rules, ruleRequiredWith):
		with := jsonNames(rules[ruleRequiredWith])[1:]
		return "With " + strings.Join(with, ", ")
	default:
		return "No"
	}
}

func hasRule(rules map[string]string, name string) bool {
	_, ok := rules[name]
	return ok
}

// schema is the JSON Schema of a component's spec: its own fields and,
// per driver, the driver's options under the driver's name.
func (b *builder) schema(c Component) (json.RawMessage, error) {
	s := b.reflector.Reflect(c.Spec)
	s.Version = ""
	s.Title = c.Type + " " + string(c.Kind)
	constrain(s, reflect.TypeOf(c.Spec))
	drivers := c.Drivers()
	if len(drivers) > 0 {
		if s.Properties == nil {
			return nil, fmt.Errorf("the %s %s has drivers but no driver field", c.Kind, c.Type)
		}
		if d, ok := s.Properties.Get("driver"); ok {
			d.Enum = nil
			for _, name := range drivers {
				d.Enum = append(d.Enum, name)
			}
		}
		for _, name := range drivers {
			options := b.reflector.Reflect(c.DriverSpecs[name])
			options.Version = ""
			options.Description = "Options of the `" + name + "` driver"
			constrain(options, reflect.TypeOf(c.DriverSpecs[name]))
			s.Properties.Set(name, options)
			s.AllOf = append(s.AllOf, &jsonschema.Schema{
				If: &jsonschema.Schema{
					Properties: props("driver", &jsonschema.Schema{Const: name}),
					Required:   []string{"driver"},
				},
				Then: &jsonschema.Schema{Required: []string{name}},
			})
		}
	}
	return json.MarshalIndent(s, "", "  ")
}

func props(name string, s *jsonschema.Schema) *orderedmap.OrderedMap[string, *jsonschema.Schema] {
	p := jsonschema.NewProperties()
	p.Set(name, s)
	return p
}

// The validate rules the reference reads.
const (
	ruleRequired           = "required"
	ruleRequiredWithout    = "required_without"
	ruleRequiredWithoutAll = "required_without_all"
	ruleRequiredWith       = "required_with"
	ruleOneOf              = "oneof"
	ruleMin                = "min"
	ruleMax                = "max"
)

// constrain adds what the validate and default tags of t's fields say to
// the schema s of t: required fields, allowed values, limits and defaults.
func constrain(s *jsonschema.Schema, t reflect.Type) {
	t = indirect(t)
	if s == nil || s.Properties == nil || t.Kind() != reflect.Struct {
		return
	}
	fs := fieldsOf(t)
	names := map[string]string{}
	for _, f := range fs {
		names[f.Name] = f.name
	}
	s.Required = nil
	groups := map[string]bool{}
	for _, f := range fs {
		p, found := s.Properties.Get(f.name)
		if !found {
			continue
		}
		rules := validateRules(f.StructField)
		if hasRule(rules, ruleRequired) {
			s.Required = append(s.Required, f.name)
		}
		for _, rule := range []string{ruleRequiredWithoutAll, ruleRequiredWithout} {
			if hasRule(rules, rule) {
				requireOneOf(s, groups, f.name, rules[rule], names)
			}
		}
		constrainField(p, f, rules)
	}
}

// requireOneOf requires at least one of name and the fields goNames names,
// once per group.
func requireOneOf(s *jsonschema.Schema, groups map[string]bool, name, goNames string, names map[string]string) {
	group := []string{name}
	for n := range strings.FieldsSeq(goNames) {
		group = append(group, names[n])
	}
	slices.Sort(group)
	key := strings.Join(group, ",")
	if groups[key] {
		return
	}
	groups[key] = true
	anyOf := make([]*jsonschema.Schema, 0, len(group))
	for _, n := range group {
		anyOf = append(anyOf, &jsonschema.Schema{Required: []string{n}})
	}
	s.AllOf = append(s.AllOf, &jsonschema.Schema{AnyOf: anyOf})
}

// constrainField adds the allowed values, limits and default of a field to
// its schema p, and constrains the fields of a nested struct.
func constrainField(p *jsonschema.Schema, f field, rules map[string]string) {
	t := indirect(f.Type)
	if oneOf, ok := rules[ruleOneOf]; ok {
		for v := range strings.FieldsSeq(oneOf) {
			p.Enum = append(p.Enum, v)
		}
	}
	limit(p, t, rules)
	if d := f.Tag.Get("default"); d != "" {
		p.Default = defaultValue(t, d)
	}
	if t.Kind() == reflect.Slice {
		if p.Items != nil {
			constrain(p.Items, t.Elem())
		}
		return
	}
	constrain(p, t)
}

func isInt(k reflect.Kind) bool {
	return k >= reflect.Int && k <= reflect.Uint64
}

func isNumber(k reflect.Kind) bool {
	return isInt(k) || k == reflect.Float32 || k == reflect.Float64
}

// limit sets the minimum and maximum of a number, or the number of items of
// a list, from the min and max rules.
func limit(p *jsonschema.Schema, t reflect.Type, rules map[string]string) {
	for _, rule := range []string{ruleMin, ruleMax} {
		v, ok := rules[rule]
		if !ok {
			continue
		}
		if isNumber(t.Kind()) {
			if rule == ruleMin {
				p.Minimum = json.Number(v)
			} else {
				p.Maximum = json.Number(v)
			}
			continue
		}
		if t.Kind() != reflect.Slice {
			continue
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			continue
		}
		if rule == ruleMin {
			p.MinItems = &n
		} else {
			p.MaxItems = &n
		}
	}
}

// defaultValue turns a default tag into a JSON value of the field's type;
// prose such as "SDK default auth" is no value and stays out of the schema.
func defaultValue(t reflect.Type, d string) any {
	value := strings.Fields(d)[0]
	switch k := t.Kind(); {
	case k == reflect.Bool:
		if v, err := strconv.ParseBool(value); err == nil {
			return v
		}
	case isInt(k):
		if v, err := strconv.ParseInt(value, 10, 64); err == nil {
			return v
		}
	case k == reflect.String && !strings.Contains(d, " "):
		return d
	}
	return nil
}

// The markers around the generated tables of a component in COMPONENTS.md.
var markerRe = regexp.MustCompile(`(?s)(<!-- reference: ([a-z]+)/([a-z0-9_]+) -->\n)(?:.*?\n)??(<!-- /reference -->)`)

// UpdateMarkdown writes the tables of refs between the markers of
// COMPONENTS.md, markdown. Every component needs its markers.
func UpdateMarkdown(markdown string, refs []Reference) (string, error) {
	byKey := map[string]Reference{}
	for _, r := range refs {
		byKey[r.Kind+"/"+r.Type] = r
	}
	found := map[string]bool{}
	out := markerRe.ReplaceAllStringFunc(markdown, func(block string) string {
		m := markerRe.FindStringSubmatch(block)
		key := m[2] + "/" + m[3]
		ref, ok := byKey[key]
		if !ok {
			return block
		}
		found[key] = true
		return m[1] + tablesMarkdown(ref) + "\n" + m[4]
	})
	var missing []string
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		if !found[key] {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		return "", errors.New("COMPONENTS.md has no markers for " + strings.Join(missing, ", "))
	}
	return out, nil
}

func tablesMarkdown(ref Reference) string {
	if len(ref.Tables) == 0 || len(ref.Tables[0].Fields) == 0 {
		return "It takes no `spec`."
	}
	var b strings.Builder
	b.WriteString("**Configuration:**\n\n")
	for i, t := range ref.Tables {
		if len(t.Fields) == 0 {
			continue
		}
		if i > 0 {
			b.WriteString("\n")
		}
		if t.Title != "" {
			b.WriteString("**" + t.Title + ":**\n\n")
		}
		b.WriteString("| Field | Type | Required | Default | Description |\n")
		b.WriteString("|-------|------|----------|---------|-------------|\n")
		for _, f := range t.Fields {
			def := "-"
			if f.Default != "" {
				def = "`" + f.Default + "`"
			}
			fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s |\n",
				f.Name, f.Type, f.Required, def, strings.ReplaceAll(f.Description, "|", `\|`))
		}
	}
	return strings.TrimSuffix(b.String(), "\n")
}
