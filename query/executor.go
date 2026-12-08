package query

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"gokeepr/catalog"
	"gokeepr/storage"
)

type Result struct {
	Null  bool
	Rows  []map[string]any
	Value float64 // для агрегаций
}

// FROM -> схема из каталога; WHERE по ключу -> границы Scan; агрегация -> Aggregator.Calc на каждое значение, затем Total.
type Executor interface {
	Execute(st Statement) (Result, error)
}

var ErrQuery = errors.New("invalid query")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrQuery, fmt.Sprintf(format, args...))
}

type Database struct {
	mu     sync.RWMutex
	engine storage.StorageEngine
}

func NewDatabase(e storage.StorageEngine) *Database { return &Database{engine: e} }

func (d *Database) Flush() error { return d.engine.Flush() }

type row map[string]string

func keys(s catalog.Schema) []string { return append([]string{s.PartitionKey}, s.ClusteringKey...) }
func columns(s catalog.Schema) map[string]catalog.ColumnType {
	m := make(map[string]catalog.ColumnType)
	for _, c := range s.Columns {
		m[c.Name] = c.Type
	}
	return m
}
func validate(s catalog.Schema) error {
	cols := columns(s)
	if len(s.Columns) == 0 || len(cols) != len(s.Columns) {
		return invalid("expected distinct columns")
	}
	seen := map[string]bool{}
	for _, k := range keys(s) {
		if _, ok := cols[k]; !ok || seen[k] {
			return invalid("invalid primary key %q", k)
		}
		seen[k] = true
	}
	return nil
}
func typed(t catalog.ColumnType, v string) (any, error) {
	switch t {
	case catalog.TypeText:
		return v, nil
	case catalog.TypeInt:
		i, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return i, nil
		}
	case catalog.TypeFloat:
		f, err := strconv.ParseFloat(v, 64)
		if err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, nil
		}
	}
	return nil, invalid("invalid numeric value %q", v)
}

// Each component sorts in its column's native order. '!' sorts before hex digits.
func component(v any) string {
	switch x := v.(type) {
	case int64:
		return fmt.Sprintf("%016x!", uint64(x)^(1<<63))
	case float64:
		if x == 0 {
			x = 0
		}
		bits := math.Float64bits(x)
		if bits>>63 == 1 {
			bits = ^bits
		} else {
			bits ^= 1 << 63
		}
		return fmt.Sprintf("%016x!", bits)
	default:
		return hex.EncodeToString([]byte(x.(string))) + "!"
	}
}
func rowPrefix(s catalog.Schema, values row, full bool) (string, error) {
	p := "rows/" + s.Table + "/"
	cols := columns(s)
	used := 0
	for _, k := range keys(s) {
		raw, ok := values[k]
		if !ok {
			if full {
				return "", invalid("missing primary key column %s", k)
			}
			break
		}
		v, err := typed(cols[k], raw)
		if err != nil {
			return "", err
		}
		p += component(v)
		used++
	}
	if !full && used != len(values) {
		return "", invalid("WHERE requires a contiguous primary key prefix")
	}
	return p, nil
}
func (d *Database) Execute(st Statement) (Result, error) {
	if st.Kind == "SELECT" {
		d.mu.RLock()
		defer d.mu.RUnlock()
	} else {
		d.mu.Lock()
		defer d.mu.Unlock()
	}
	var res Result
	schemaKey := "schema/" + st.Table
	data, err := d.engine.Get(schemaKey)
	if st.Kind == "CREATE" {
		if err == nil {
			return res, invalid("table %s already exists", st.Table)
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return res, err
		}
		if err = validate(st.Schema); err != nil {
			return res, err
		}
		data, err = json.Marshal(st.Schema)
		if err != nil {
			return res, err
		}
		return res, d.engine.Put(schemaKey, data)
	}
	if errors.Is(err, storage.ErrNotFound) {
		return res, invalid("unknown table %s", st.Table)
	}
	if err != nil {
		return res, err
	}
	var s catalog.Schema
	if err = json.Unmarshal(data, &s); err != nil {
		return res, err
	}
	switch st.Kind {
	case "INSERT":
		return res, d.insert(s, st)
	case "DELETE":
		if len(st.Where) != len(keys(s)) {
			return res, invalid("DELETE requires the full primary key")
		}
		k, err := rowPrefix(s, st.Where, true)
		if err != nil {
			return res, err
		}
		return res, d.engine.Delete(k)
	case "SELECT":
		return d.selectRows(s, st)
	default:
		return res, invalid("unknown statement")
	}
}
func (d *Database) insert(s catalog.Schema, st Statement) error {
	if len(st.Columns) != len(st.Values) {
		return invalid("column/value count mismatch")
	}
	cols := columns(s)
	r := row{}
	for i, k := range st.Columns {
		t, ok := cols[k]
		if !ok {
			return invalid("unknown column %s", k)
		}
		if _, ok = r[k]; ok {
			return invalid("duplicate column %s", k)
		}
		if _, err := typed(t, st.Values[i]); err != nil {
			return err
		}
		r[k] = st.Values[i]
	}
	key, err := rowPrefix(s, r, true)
	if err != nil {
		return err
	}
	prev, err := d.engine.Get(key)
	if err == nil {
		var old row
		if err = json.Unmarshal(prev, &old); err != nil {
			return err
		}
		for k, v := range old {
			if _, ok := r[k]; !ok {
				r[k] = v
			}
		}
	} else if !errors.Is(err, storage.ErrNotFound) {
		return err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return d.engine.Put(key, data)
}
func (d *Database) selectRows(s catalog.Schema, st Statement) (Result, error) {
	var res Result
	prefix, err := rowPrefix(s, st.Where, false)
	if err != nil {
		return res, err
	}
	cols := columns(s)
	selected := st.Columns
	if len(selected) == 0 {
		for _, c := range s.Columns {
			selected = append(selected, c.Name)
		}
	}
	for _, k := range selected {
		if _, ok := cols[k]; !ok {
			return res, invalid("unknown column %s", k)
		}
	}
	var agg *aggregate
	if st.Agg != "" {
		agg, err = newAggregate(st.Agg)
		if err != nil {
			return res, err
		}
		if !(st.Agg == AggCount && st.AggCol == "*") {
			t, ok := cols[st.AggCol]
			if !ok || t == catalog.TypeText && st.Agg != AggCount {
				return res, invalid("invalid column for %s", st.Agg)
			}
		}
	} else {
		res.Rows = []map[string]any{}
	}
	it := d.engine.Scan(prefix, prefix+"~")
	defer it.Close()
	for it.Next() {
		if agg != nil && st.AggCol == "*" {
			agg.Calc(0)
			continue
		}
		var r row
		if err = json.Unmarshal(it.Value(), &r); err != nil {
			return res, err
		}
		if agg != nil {
			raw, ok := r[st.AggCol]
			if !ok && st.AggCol != "*" {
				continue
			}
			var x float64
			if st.Agg != AggCount {
				x, err = strconv.ParseFloat(raw, 64)
				if err != nil {
					return res, err
				}
			}
			agg.Calc(x)
			continue
		}
		out := map[string]any{}
		for _, k := range selected {
			v, ok := r[k]
			if !ok {
				out[k] = nil
				continue
			}
			out[k], err = typed(cols[k], v)
			if err != nil {
				return res, err
			}
		}
		res.Rows = append(res.Rows, out)
	}
	if err = it.Err(); err != nil {
		return res, err
	}
	if agg != nil {
		res.Value, err = agg.Total()
		res.Null = agg.count == 0 && st.Agg != AggCount && st.Agg != AggSum
	}
	return res, err
}
