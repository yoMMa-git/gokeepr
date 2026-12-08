package query

import (
	"fmt"
	"gokeepr/catalog"
	"regexp"
	"strings"
)

type AggFunc string

const (
	AggNone  AggFunc = ""
	AggCount AggFunc = "COUNT"
	AggSum   AggFunc = "SUM"
	AggMin   AggFunc = "MIN"
	AggMax   AggFunc = "MAX"
	AggAvg   AggFunc = "AVG"
)

type Statement struct {
	Schema  catalog.Schema
	Kind    string // "CREATE", "INSERT", "SELECT", "DELETE"
	Table   string
	Columns []string
	Values  []string
	Where   map[string]string // фильтрация по ключевым колонкам
	Agg     AggFunc
	AggCol  string
}

// CQL -> Statement
type Parser interface {
	Parse(query string) (Statement, error)
}

var lex = regexp.MustCompile(`^([[:space:]]+|'([^']|'')*'|[a-zA-Z_][a-zA-Z0-9_]*|[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?|[(),;=*])`)
var identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

type CQL struct{}
type tokens struct {
	items []string
	err   error
}

func (t *tokens) peek() string {
	if len(t.items) == 0 {
		return ""
	}
	return t.items[0]
}
func (t *tokens) take() string {
	v := t.peek()
	if len(t.items) > 0 {
		t.items = t.items[1:]
	} else {
		t.fail("unexpected end of query")
	}
	return v
}
func (t *tokens) fail(msg string) {
	if t.err == nil {
		t.err = fmt.Errorf("%s near %q", msg, t.peek())
	}
}
func (t *tokens) accept(v string) bool {
	if strings.EqualFold(t.peek(), v) {
		t.take()
		return true
	}
	return false
}
func (t *tokens) want(v string) {
	if !t.accept(v) {
		t.fail("expected " + v)
	}
}
func (t *tokens) id() string {
	if !identifier.MatchString(t.peek()) {
		t.fail("expected identifier")
	}
	return strings.ToLower(t.take())
}
func (t *tokens) value() string {
	v := t.take()
	if strings.HasPrefix(v, "'") {
		return strings.ReplaceAll(v[1:len(v)-1], "''", "'")
	}
	if v == "" || strings.ContainsAny(v, "(),;=*") || identifier.MatchString(v) {
		t.fail("expected number or quoted string")
	}
	return v
}
func (t *tokens) ids() []string {
	out := []string{t.id()}
	for t.accept(",") {
		out = append(out, t.id())
	}
	return out
}
func (CQL) Parse(input string) (Statement, error) {
	var s Statement
	t := tokens{}
	for len(input) > 0 {
		v := lex.FindString(input)
		if v == "" {
			return s, fmt.Errorf("unexpected character %q", []rune(input[:1])[0])
		}
		if strings.TrimSpace(v) != "" {
			t.items = append(t.items, v)
		}
		input = input[len(v):]
	}
	s.Kind = strings.ToUpper(t.take())
	switch s.Kind {
	case "CREATE":
		t.want("TABLE")
		s.Table = t.id()
		t.want("(")
		schema := catalog.Schema{Table: s.Table}
		for {
			if t.accept("PRIMARY") {
				t.want("KEY")
				t.want("(")
				keys := t.ids()
				schema.PartitionKey = keys[0]
				schema.ClusteringKey = keys[1:]
				t.want(")")
				break
			}
			name := t.id()
			typ, ok := map[string]catalog.ColumnType{"text": catalog.TypeText, "int": catalog.TypeInt, "float": catalog.TypeFloat}[t.id()]
			if !ok {
				t.fail("unknown type")
			}
			schema.Columns = append(schema.Columns, catalog.Column{Name: name, Type: typ})
			if t.accept("PRIMARY") {
				t.want("KEY")
				schema.PartitionKey = name
				break
			}
			if !t.accept(",") {
				break
			}
		}
		t.want(")")
		s.Schema = schema
	case "INSERT":
		t.want("INTO")
		s.Table = t.id()
		t.want("(")
		s.Columns = t.ids()
		t.want(")")
		t.want("VALUES")
		t.want("(")
		s.Values = []string{t.value()}
		for t.accept(",") {
			s.Values = append(s.Values, t.value())
		}
		t.want(")")
	case "SELECT":
		if t.accept("*") {
		} else if len(t.items) > 1 && t.items[1] == "(" {
			s.Agg = AggFunc(strings.ToUpper(t.id()))
			t.want("(")
			if t.accept("*") {
				s.AggCol = "*"
			} else {
				s.AggCol = t.id()
			}
			t.want(")")
		} else {
			s.Columns = t.ids()
		}
		t.want("FROM")
		s.Table = t.id()
	case "DELETE":
		t.want("FROM")
		s.Table = t.id()
	default:
		t.fail("unknown statement")
	}
	if (s.Kind == "SELECT" || s.Kind == "DELETE") && t.accept("WHERE") {
		s.Where = map[string]string{}
		for {
			k := t.id()
			if _, ok := s.Where[k]; ok {
				t.fail("duplicate condition")
			}
			t.want("=")
			s.Where[k] = t.value()
			if !t.accept("AND") {
				break
			}
		}
	}
	t.accept(";")
	if len(t.items) > 0 {
		t.fail("unexpected token")
	}
	return s, t.err
}
