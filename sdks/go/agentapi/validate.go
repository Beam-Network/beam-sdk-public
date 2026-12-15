package agentapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// shape is what an answer of a schema must carry (shapes_gen.go): the fields it requires, how to
// read each field, and the field groups of which exactly one must be set (a oneOf).
//
// A field's code: "s" a scalar (string, number, boolean), "a" any JSON value, "m" a map, "r:Name"
// an object of the schema Name, "u:A|B" one of the schemas A and B, "l:<code>" a list.
type shape struct {
	required  []string
	fields    map[string]string
	exclusive [][]string
}

// offContract is the way an answer departs from the contract: where, and how.
type offContract struct{ path, problem string }

func (e *offContract) Error() string { return e.path + " " + e.problem }

func isNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func firstByte(raw json.RawMessage) byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0
	}
	return trimmed[0]
}

// checkValue checks an answer's value against a field code, before it is decoded: the fields
// each object requires, the branch of a union, a null where a value is needed. The types of the
// values are checked when they are decoded.
func checkValue(raw json.RawMessage, code, path string, nullable bool) error {
	if isNull(raw) {
		if nullable || code == "a" {
			return nil
		}
		return &offContract{path, "is null"}
	}
	switch {
	case code == "s", code == "a", code == "m":
		return nil
	case strings.HasPrefix(code, "r:"):
		return checkObject(raw, strings.TrimPrefix(code, "r:"), path)
	case strings.HasPrefix(code, "u:"):
		_, err := chooseBranchAt(raw, strings.Split(strings.TrimPrefix(code, "u:"), "|"), path)
		return err
	case strings.HasPrefix(code, "l:"):
		if firstByte(raw) != '[' {
			return &offContract{path, "is not a list"}
		}
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return &offContract{path, "is not a list"}
		}
		for index, item := range items {
			if err := checkValue(item, strings.TrimPrefix(code, "l:"), fmt.Sprintf("%s[%d]", path, index), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkObject checks an object of a schema: its required fields, and each field it carries.
func checkObject(raw json.RawMessage, schema, path string) error {
	s := shapes[schema]
	if s == nil {
		return nil
	}
	if firstByte(raw) != '{' {
		return &offContract{path, "is not an object"}
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return &offContract{path, "is not an object"}
	}
	for _, name := range s.required {
		if _, ok := fields[name]; !ok {
			return &offContract{path + "." + name, "is required"}
		}
	}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		code, known := s.fields[name]
		if !known {
			continue
		}
		// A required nested object, list or map the agent has none of comes as null (a Go
		// pointer, slice or map without omitempty); an optional field may come as null too.
		nullable := code != "s" || !contains(s.required, name)
		if err := checkValue(fields[name], code, path+"."+name, nullable); err != nil {
			return err
		}
	}
	return nil
}

func contains(values []string, value string) bool {
	for _, item := range values {
		if item == value {
			return true
		}
	}
	return false
}

// chooseBranch is the branch of a union a value is: the first schema whose fields the value
// carries and whose checks it passes; a branch that is not an object schema (a map) when it
// carries none of the others' fields. A value that carries a schema's fields but fails its
// checks is off the contract.
func chooseBranch(raw json.RawMessage, branches ...string) (string, error) {
	branch, err := chooseBranchAt(raw, branches, "$")
	if err != nil {
		return "", fmt.Errorf("the local agent answer does not match the contract: %w", err)
	}
	return branch, nil
}

func chooseBranchAt(raw json.RawMessage, branches []string, path string) (string, error) {
	if firstByte(raw) != '{' {
		return "", &offContract{path, "is not an object"}
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return "", &offContract{path, "is not an object"}
	}
	fallback := ""
	var failure error
	for _, branch := range branches {
		s := shapes[branch]
		if s == nil {
			fallback = branch
			continue
		}
		carries := false
		for name := range fields {
			if _, ok := s.fields[name]; ok {
				carries = true
				break
			}
		}
		if !carries {
			continue
		}
		err := checkObject(raw, branch, path)
		if err == nil {
			return branch, nil
		}
		if failure == nil {
			failure = err
		}
	}
	if failure != nil {
		return "", failure
	}
	if fallback != "" {
		return fallback, nil
	}
	for _, branch := range branches {
		if checkObject(raw, branch, path) == nil {
			return branch, nil
		}
	}
	return "", &offContract{path, "matches none of " + strings.Join(branches, ", ")}
}

// checkExclusive checks a request body's oneOf: exactly one group of fields is set.
func checkExclusive(schema string, fields map[string]json.RawMessage) error {
	s := shapes[schema]
	if s == nil || len(s.exclusive) == 0 {
		return nil
	}
	present := 0
	var names []string
	for _, group := range s.exclusive {
		names = append(names, strings.Join(group, "+"))
		all := true
		for _, name := range group {
			value, ok := fields[name]
			all = all && ok && !isNull(value)
		}
		if all {
			present++
		}
	}
	if present != 1 {
		return invalid("%s takes exactly one of %s", schema, strings.Join(names, " or "))
	}
	return nil
}

// marshalJSON is json.Marshal without HTML escaping, as the agent reads it.
func marshalJSON(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimRight(out.Bytes(), "\n"), nil
}

// marshalWithEmpty marshals value, then sets the fields named in empty (name and JSON pairs) to
// their empty JSON: the optional lists and maps that are empty but not nil, which omitempty
// leaves out.
func marshalWithEmpty(value any, empty []string) ([]byte, error) {
	data, err := marshalJSON(value)
	if err != nil || len(empty) == 0 {
		return data, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for index := 0; index+1 < len(empty); index += 2 {
		fields[empty[index]] = json.RawMessage(empty[index+1])
	}
	return marshalJSON(fields)
}

// decodePayload decodes a message payload (standard base64).
func decodePayload(payload string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(payload)
}
