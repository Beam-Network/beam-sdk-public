package codegen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// Node is one JSON value of the contract, objects keeping the order of their keys: the generated
// types list their fields, and the operations their parameters, in the contract's order.
type Node struct {
	// Kind is 'o' (object), 'a' (array), 's' (string), 'n' (number), 'b' (boolean) or 'z' (null).
	Kind   byte
	Keys   []string
	Fields map[string]*Node
	Items  []*Node
	Str    string
	Num    json.Number
	Bool   bool
}

// ParseJSON reads one JSON document.
func ParseJSON(data []byte) (*Node, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	node, err := parseValue(decoder)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing data after the JSON document")
	}
	return node, nil
}

func parseValue(decoder *json.Decoder) (*Node, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			node := &Node{Kind: 'o', Fields: map[string]*Node{}}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, fmt.Errorf("object key %v is not a string", keyToken)
				}
				item, err := parseValue(decoder)
				if err != nil {
					return nil, err
				}
				node.Set(key, item)
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			return node, nil
		case '[':
			node := &Node{Kind: 'a'}
			for decoder.More() {
				item, err := parseValue(decoder)
				if err != nil {
					return nil, err
				}
				node.Items = append(node.Items, item)
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			return node, nil
		}
		return nil, fmt.Errorf("unexpected %v", value)
	case string:
		return &Node{Kind: 's', Str: value}, nil
	case json.Number:
		return &Node{Kind: 'n', Num: value}, nil
	case bool:
		return &Node{Kind: 'b', Bool: value}, nil
	case nil:
		return &Node{Kind: 'z'}, nil
	}
	return nil, fmt.Errorf("unexpected token %v", token)
}

// Get is the value of key in an object, or nil (also on a nil node or a non-object).
func (n *Node) Get(key string) *Node {
	if n == nil || n.Kind != 'o' {
		return nil
	}
	return n.Fields[key]
}

// Has reports whether an object has key.
func (n *Node) Has(key string) bool {
	return n.Get(key) != nil
}

// Text is a string node's value, or "".
func (n *Node) Text() string {
	if n == nil || n.Kind != 's' {
		return ""
	}
	return n.Str
}

// Set sets key in an object, keeping its place when it is already there.
func (n *Node) Set(key string, value *Node) {
	if _, ok := n.Fields[key]; !ok {
		n.Keys = append(n.Keys, key)
	}
	n.Fields[key] = value
}

// Strings is the strings of an array node.
func (n *Node) Strings() []string {
	if n == nil || n.Kind != 'a' {
		return nil
	}
	out := make([]string, 0, len(n.Items))
	for _, item := range n.Items {
		out = append(out, item.Text())
	}
	return out
}

// Plain is the value as encoding/json decodes it into an interface{} (objects as
// map[string]interface{}, numbers as float64).
func (n *Node) Plain() interface{} {
	if n == nil {
		return nil
	}
	switch n.Kind {
	case 'o':
		out := make(map[string]interface{}, len(n.Keys))
		for _, key := range n.Keys {
			out[key] = n.Fields[key].Plain()
		}
		return out
	case 'a':
		out := make([]interface{}, 0, len(n.Items))
		for _, item := range n.Items {
			out = append(out, item.Plain())
		}
		return out
	case 's':
		return n.Str
	case 'n':
		value, _ := n.Num.Float64()
		return value
	case 'b':
		return n.Bool
	}
	return nil
}
