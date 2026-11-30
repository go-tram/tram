// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package componentdoc reads the fields of the components from the tables of
// COMPONENTS.md, so the UI shows them without a second description to keep
// up to date.
package componentdoc

import (
	"regexp"
	"strings"
)

// Field is a row of a field table.
type Field struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Required    string `json:"required,omitempty"`
	Default     string `json:"default,omitempty"`
	Description string `json:"description"`
}

// Component holds the fields of a component and of each of its drivers.
type Component struct {
	Kind    string             `json:"kind"`
	Type    string             `json:"type"`
	Fields  []Field            `json:"fields,omitempty"`
	Drivers map[string][]Field `json:"drivers,omitempty"`
}

var (
	headingRe = regexp.MustCompile(`^### .*\b(Source|Stage|Sink)$`)
	typeRe    = regexp.MustCompile("^\\*\\*Type:\\*\\* `([^`]+)`")
	// **NATS driver options (`nats`):** or **CEL driver options:** ...
	driverRe = regexp.MustCompile("^\\*\\*(.+?) driver options(?: \\(`([^`]+)`\\))?:\\*\\*")
	linkRe   = regexp.MustCompile(`\[([^\]]+)\]\([^)]*\)`)
)

// parser walks COMPONENTS.md line by line.
type parser struct {
	out     map[string]map[string]Component
	current *Component
	drivers map[string]*[]Field
	target  *[]Field
	columns []string
}

// Parse returns the components of markdown by kind and type. A component's
// own fields are the table after **Configuration:**, a driver's the table
// after **<Name> driver options (`name`):**; other tables are left out.
func Parse(markdown string) map[string]map[string]Component {
	p := &parser{out: map[string]map[string]Component{}}
	for line := range strings.SplitSeq(markdown, "\n") {
		p.line(strings.TrimSpace(line))
	}
	p.flush()
	return p.out
}

func (p *parser) line(line string) {
	if m := headingRe.FindStringSubmatch(line); m != nil {
		p.flush()
		p.current = &Component{Kind: strings.ToLower(m[1])}
		p.drivers = map[string]*[]Field{}
		return
	}
	if strings.HasPrefix(line, "## ") || strings.HasPrefix(line, "### ") {
		p.flush()
		return
	}
	if p.current == nil {
		return
	}
	switch {
	case typeRe.MatchString(line):
		p.current.Type = typeRe.FindStringSubmatch(line)[1]
	case strings.HasPrefix(line, "**Configuration:**"):
		p.startTable(&p.current.Fields)
	case driverRe.MatchString(line):
		m := driverRe.FindStringSubmatch(line)
		name := m[2]
		if name == "" {
			name = strings.ToLower(strings.Fields(m[1])[0])
		}
		if p.drivers[name] == nil {
			p.drivers[name] = &[]Field{}
		}
		p.startTable(p.drivers[name])
	case strings.HasPrefix(line, "|"):
		p.row(line)
	case strings.HasPrefix(line, "**"):
		// Another bold heading ends the table it might have been waiting for.
		p.target = nil
	}
}

func (p *parser) startTable(target *[]Field) {
	p.target, p.columns = target, nil
}

func (p *parser) row(line string) {
	if p.target == nil {
		return
	}
	cells := cells(line)
	if p.columns == nil {
		p.columns = cells
		return
	}
	if strings.Trim(strings.Join(cells, ""), "-: ") == "" {
		return
	}
	*p.target = append(*p.target, field(p.columns, cells))
}

func (p *parser) flush() {
	c := p.current
	p.current, p.target = nil, nil
	if c == nil || c.Type == "" {
		return
	}
	p.groupDottedFields(c)
	for name, fields := range p.drivers {
		if len(*fields) == 0 {
			continue
		}
		if c.Drivers == nil {
			c.Drivers = map[string][]Field{}
		}
		c.Drivers[name] = *fields
	}
	if p.out[c.Kind] == nil {
		p.out[c.Kind] = map[string]Component{}
	}
	p.out[c.Kind][c.Type] = *c
}

// groupDottedFields moves fields like local.key, which some tables list
// among the component's own, to the driver local, unless local is a field
// of its own.
func (p *parser) groupDottedFields(c *Component) {
	own := map[string]bool{}
	for _, f := range c.Fields {
		own[f.Name] = true
	}
	kept := c.Fields[:0]
	for _, f := range c.Fields {
		prefix, rest, found := strings.Cut(f.Name, ".")
		if !found || own[prefix] {
			kept = append(kept, f)
			continue
		}
		if p.drivers[prefix] == nil {
			p.drivers[prefix] = &[]Field{}
		}
		f.Name = rest
		*p.drivers[prefix] = append(*p.drivers[prefix], f)
	}
	c.Fields = kept
}

// cells splits a table row at the pipes that are not escaped.
func cells(line string) []string {
	line = strings.TrimPrefix(strings.TrimSuffix(line, "|"), "|")
	var parts []string
	var cell strings.Builder
	for i := 0; i < len(line); i++ {
		switch {
		case line[i] == '\\' && i+1 < len(line) && line[i+1] == '|':
			cell.WriteByte('|')
			i++
		case line[i] == '|':
			parts = append(parts, strings.TrimSpace(cell.String()))
			cell.Reset()
		default:
			cell.WriteByte(line[i])
		}
	}
	return append(parts, strings.TrimSpace(cell.String()))
}

// field reads a row by the names of the table's columns, which differ
// between tables.
func field(columns, cells []string) Field {
	var f Field
	for i, column := range columns {
		if i >= len(cells) {
			break
		}
		value := clean(cells[i])
		switch strings.ToLower(column) {
		case "field":
			f.Name = strings.Trim(value, "`")
		case "type":
			f.Type = value
		case "required":
			f.Required = value
		case "default":
			if value != "-" {
				f.Default = strings.Trim(value, "`")
			}
		case "description":
			f.Description = value
		}
	}
	return f
}

// clean keeps the text of links.
func clean(s string) string {
	return linkRe.ReplaceAllString(s, "$1")
}
