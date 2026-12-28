package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/structured"
)

// configDocument holds at most the last parsed configuration for one query.
// Neither user data nor mutable decoder state is retained by a prepared plan.
type configDocument struct {
	text string
	yaml bool
	root any
}

func parseConfig(text string, yaml bool) (any, error) {
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("empty input")
	}
	if !yaml {
		return structured.TOML(strings.NewReader(text))
	}
	read := structured.YAMLReader(strings.NewReader(text))
	root, err := read()
	if err != nil {
		return nil, err
	}
	if _, err := read(); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("expected one YAML document")
		}
		return nil, err
	}
	return root, nil
}

func configArity(name string) int {
	if strings.HasSuffix(name, "_GET") || strings.HasSuffix(name, "_EXISTS") {
		return 2
	}
	return 1
}

func evalConfigDocument(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	n := configArity(ex.Name)
	if len(ex.Args) != n {
		return nil, fmt.Errorf("%s expects %d arguments", ex.Name, n)
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil || v == nil {
		return nil, err
	}
	var path any
	if n == 2 {
		path, err = evalExpr(env, ex.Args[1], row)
		if err != nil || path == nil {
			return nil, err
		}
	}
	var doc configDocument
	return doc.eval(ex.Name, v, path)
}

func (d *configDocument) eval(name string, value, path any) (any, error) {
	if value == nil || (configArity(name) == 2 && path == nil) {
		return nil, nil
	}
	text := valueText(value)
	yaml := strings.HasPrefix(name, "YAML_")
	if text == "" || d.text != text || d.yaml != yaml {
		root, err := parseConfig(text, yaml)
		if err != nil {
			if structured.Available && (strings.HasSuffix(name, "_VALID") || strings.HasSuffix(name, "_EXISTS")) {
				return false, nil
			}
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		*d = configDocument{text: text, yaml: yaml, root: root}
	}
	switch {
	case strings.HasSuffix(name, "_VALID"):
		return true, nil
	case strings.HasSuffix(name, "_PARSE"):
		return strings.TrimSpace(text), nil
	}
	v, found, err := lookupConfig(d.root, valueText(path), yaml)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(name, "_EXISTS") {
		return found, nil
	}
	// Never share a mutable result with another field, row or stream consumer.
	switch v.(type) {
	case map[string]any, []any:
		*d = configDocument{}
	}
	return v, nil
}

func lookupConfig(root any, path string, yaml bool) (any, bool, error) {
	if path == "" {
		return nil, false, nil
	}
	// Preserve case-insensitive lookup of unambiguous top-level YAML names.
	if m, ok := root.(map[string]any); yaml && ok && !strings.ContainsAny(path, ".[") {
		if v, ok := m[path]; ok {
			return v, true, nil
		}
		var found bool
		var result any
		for k, v := range m {
			if strings.EqualFold(k, path) {
				if found {
					return nil, false, fmt.Errorf("ambiguous YAML key %q", path)
				}
				found, result = true, v
			}
		}
		return result, found, nil
	}
	v, found := lookupDocumentPath(root, cachedJSONPath(path))
	return v, found, nil
}

type configProjection struct {
	index int
	name  string
	value rawValueEvaluator
	path  *Literal
}

// Resolve direct input columns once, alongside the other cached projections.
// Parameter values are read only when executing a private copy of the plan.
func compileConfigProjections(plan *simpleSelectPlan) {
	for i := range plan.projs {
		call, ok := plan.projs[i].expr.(*FuncCall)
		if !ok {
			continue
		}
		switch call.Name {
		case "YAML_GET", "YAML_EXISTS", "YAML_VALID", "TOML_GET", "TOML_EXISTS", "TOML_VALID":
		default:
			continue
		}
		if len(call.Args) != configArity(call.Name) || call.Distinct || call.Star || call.Filter != nil || call.Over != nil {
			continue
		}
		if _, ok := call.Args[0].(*VarRef); !ok {
			continue
		}
		value := compileRawConversionInput(plan.colIndex, call.Args[0])
		if value == nil {
			continue
		}
		var path *Literal
		if len(call.Args) == 2 {
			path, ok = call.Args[1].(*Literal)
			if !ok {
				continue
			}
		}
		plan.configFields = append(plan.configFields, configProjection{i, call.Name, value, path})
	}
}

func bindSimpleSelectExecution(plan *simpleSelectPlan, env ExecEnv) {
	bindSimplePlanClock(plan, env)
	if len(plan.configFields) == 0 {
		return
	}
	plan.projs = slices.Clone(plan.projs)
	doc := &configDocument{}
	for _, field := range plan.configFields {
		var key any
		if field.path != nil {
			key = field.path.Val
		}
		plan.projs[field.index].value = func(row []any) (any, error) {
			v, err := field.value(row)
			if err != nil {
				return nil, err
			}
			return doc.eval(field.name, v, key)
		}
	}
}

func evalJSONCheck(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	exists := ex.Name == "JSON_EXISTS"
	if (!exists && len(ex.Args) != 1) || (exists && len(ex.Args) != 2) {
		return nil, fmt.Errorf("%s: invalid argument count", ex.Name)
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil || v == nil {
		return nil, err
	}
	if !exists {
		switch x := v.(type) {
		case string:
			return json.Valid([]byte(x)), nil
		case []byte:
			return json.Valid(x), nil
		case json.RawMessage:
			return json.Valid(x), nil
		default:
			_, err := json.Marshal(v)
			return err == nil, nil
		}
	}
	key, err := evalExpr(env, ex.Args[1], row)
	if err != nil || key == nil {
		return nil, err
	}
	path, _ := key.(string)
	parts := cachedJSONPath(path)
	if len(parts) == 0 {
		return false, nil
	}
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case []byte:
		text = string(x)
	case json.RawMessage:
		text = string(x)
	default:
		_, found := lookupDocumentPath(v, parts)
		return found, nil
	}
	var found bool
	s := fastJSON{b: text}
	s.skipSpace()
	_, ok := s.scanField(parts, 0, &found)
	s.skipSpace()
	if ok && s.i == len(text) {
		return found, nil
	}
	// Escapes and numbers outside float64 range are valid JSON too.
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var root any
	if dec.Decode(&root) != nil || dec.Decode(new(any)) != io.EOF {
		return false, nil
	}
	_, found = lookupDocumentPath(root, parts)
	return found, nil
}
