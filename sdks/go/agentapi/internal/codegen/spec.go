package codegen

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// Methods are the HTTP methods an operation of the contract may use, in the order the contract
// is read.
var Methods = []string{"get", "post", "put", "patch", "delete"}

const (
	schemaPrefix = "#/components/schemas/"
	ndjson       = "application/x-ndjson"
	binaryMedia  = "application/octet-stream"
)

// ReadOptionalFields are answer fields the contract requires that an agent of the same local API
// may still leave out: they came after the first agents of local API 14. Their types make them
// optional (nil when absent: not said).
var ReadOptionalFields = map[string]string{
	"content_verified": "agents before the Room platform's keeper do not send it",
}

// typeKeywords constrain a schema's type; a schema with none of them takes any JSON value.
var typeKeywords = []string{"$ref", "oneOf", "const", "enum", "type"}

// Spec is the contract, its inline object schemas named (NameInlineSchemas).
type Spec struct {
	Root    *Node
	Schemas *Node
}

// ReadSpec reads the contract at path.
func ReadSpec(path string) (*Spec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseSpec(data)
}

// ParseSpec reads the contract from its JSON text.
func ParseSpec(data []byte) (*Spec, error) {
	root, err := ParseJSON(data)
	if err != nil {
		return nil, fmt.Errorf("the contract is not JSON: %w", err)
	}
	schemas := root.Get("components").Get("schemas")
	if schemas == nil {
		return nil, fmt.Errorf("the contract has no components.schemas")
	}
	spec := &Spec{Root: root, Schemas: schemas}
	if err := spec.nameInlineSchemas(); err != nil {
		return nil, err
	}
	return spec, nil
}

// RefName is the schema a $ref names.
func RefName(ref string) (string, error) {
	if !strings.HasPrefix(ref, schemaPrefix) {
		return "", fmt.Errorf("unsupported $ref %s", ref)
	}
	return strings.TrimPrefix(ref, schemaPrefix), nil
}

func refNode(name string) *Node {
	node := &Node{Kind: 'o', Fields: map[string]*Node{}}
	node.Set("$ref", &Node{Kind: 's', Str: schemaPrefix + name})
	return node
}

// pascal is a snake_case or kebab-case name in PascalCase, as the TypeScript and Python
// generators name inline schemas.
func pascal(name string) string {
	var out strings.Builder
	upper := true
	for _, r := range name {
		if r == '_' || r == '-' {
			upper = true
			continue
		}
		if upper && r >= 'a' && r <= 'z' {
			r -= 'a' - 'A'
		}
		upper = false
		out.WriteRune(r)
	}
	return out.String()
}

// IsSuccess reports a success status: 2xx, and 101 for an operation whose connection becomes a
// byte stream.
func IsSuccess(code string) bool {
	return strings.HasPrefix(code, "2") || code == "101"
}

// nameInlineSchemas names the contract's inline object schemas in components.schemas: a
// property's object is <Schema><Property>, an array property's item <Schema><Property>Item, a
// success answer's object <OperationId>Response (the names the TypeScript and Python generators
// give them).
func (s *Spec) nameInlineSchemas() error {
	hoist := func(schema *Node, name string) (*Node, error) {
		if schema == nil || schema.Get("type").Text() != "object" || schema.Get("properties") == nil || len(schema.Get("properties").Keys) == 0 {
			return schema, nil
		}
		if s.Schemas.Has(name) {
			return nil, fmt.Errorf("the inline schema %s collides with a named schema", name)
		}
		s.Schemas.Set(name, schema)
		return refNode(name), nil
	}
	names := append([]string(nil), s.Schemas.Keys...)
	for _, name := range names {
		properties := s.Schemas.Get(name).Get("properties")
		if properties == nil {
			continue
		}
		for _, field := range append([]string(nil), properties.Keys...) {
			value := properties.Get(field)
			property := name + pascal(field)
			if value.Get("type").Text() == "array" {
				items, err := hoist(value.Get("items"), property+"Item")
				if err != nil {
					return err
				}
				if items != nil {
					value.Set("items", items)
				}
				continue
			}
			hoisted, err := hoist(value, property)
			if err != nil {
				return err
			}
			properties.Set(field, hoisted)
		}
	}
	for _, operation := range s.Operations() {
		for _, code := range operation.Node.Get("responses").Keys {
			if !IsSuccess(code) {
				continue
			}
			content := operation.Node.Get("responses").Get(code).Get("content")
			if content == nil {
				continue
			}
			for _, media := range content.Keys {
				entry := content.Get(media)
				hoisted, err := hoist(entry.Get("schema"), pascal(operation.ID)+"Response")
				if err != nil {
					return err
				}
				if hoisted != nil {
					entry.Set("schema", hoisted)
				}
			}
		}
	}
	return nil
}

// SpecOperation is one operation of the contract as it is written.
type SpecOperation struct {
	ID     string
	Method string
	Path   string
	Item   *Node
	Node   *Node
}

// Operations lists the contract's operations in the contract's order.
func (s *Spec) Operations() []SpecOperation {
	var out []SpecOperation
	paths := s.Root.Get("paths")
	for _, path := range paths.Keys {
		item := paths.Get(path)
		for _, method := range Methods {
			operation := item.Get(method)
			if operation == nil {
				continue
			}
			out = append(out, SpecOperation{
				ID:     operation.Get("operationId").Text(),
				Method: strings.ToUpper(method),
				Path:   path,
				Item:   item,
				Node:   operation,
			})
		}
	}
	return out
}

// Resolve follows a parameter's, response's or header's $ref.
func (s *Spec) Resolve(value *Node) (*Node, error) {
	ref := value.Get("$ref").Text()
	if ref == "" {
		return value, nil
	}
	parts := strings.Split(ref, "/")
	if len(parts) != 4 || parts[0] != "#" || parts[1] != "components" {
		return nil, fmt.Errorf("unsupported $ref %s", ref)
	}
	resolved := s.Root.Get("components").Get(parts[2]).Get(parts[3])
	if resolved == nil {
		return nil, fmt.Errorf("$ref %s names nothing", ref)
	}
	return resolved, nil
}

// references collects the schema names value reaches, through references.
func (s *Spec) references(value *Node, found map[string]bool) {
	if value == nil {
		return
	}
	switch value.Kind {
	case 'o':
		if ref := value.Get("$ref"); ref != nil && ref.Kind == 's' {
			if name, err := RefName(ref.Str); err == nil {
				if !found[name] {
					found[name] = true
					s.references(s.Schemas.Get(name), found)
				}
			} else if resolved, err := s.Resolve(value); err == nil {
				s.references(resolved, found)
			}
		}
		for _, key := range value.Keys {
			s.references(value.Get(key), found)
		}
	case 'a':
		for _, item := range value.Items {
			s.references(item, found)
		}
	}
}

// RequestSchemas are the schemas request bodies reach (requests), and of them those no answer
// reaches (requestOnly): requestOnly schemas take their required nested objects by value.
func (s *Spec) RequestSchemas() (requests map[string]bool, requestOnly map[string]bool) {
	requests = map[string]bool{}
	answers := map[string]bool{}
	for _, operation := range s.Operations() {
		if body := operation.Node.Get("requestBody"); body != nil {
			s.references(body, requests)
		}
		s.references(operation.Node.Get("responses"), answers)
	}
	requestOnly = map[string]bool{}
	for name := range requests {
		if !answers[name] {
			requestOnly[name] = true
		}
	}
	return requests, requestOnly
}

// Parameter is one parameter of an operation.
type Parameter struct {
	Name     string
	In       string
	Required bool
	Schema   *Node
	Doc      string
}

// Parameters are the operation's parameters, path-level ones first, their $ref followed.
func (s *Spec) Parameters(operation SpecOperation) ([]Parameter, error) {
	var out []Parameter
	all := append(append([]*Node(nil), operation.Item.Get("parameters").itemsOrNil()...), operation.Node.Get("parameters").itemsOrNil()...)
	for _, value := range all {
		resolved, err := s.Resolve(value)
		if err != nil {
			return nil, err
		}
		out = append(out, Parameter{
			Name:     resolved.Get("name").Text(),
			In:       resolved.Get("in").Text(),
			Required: resolved.Get("required") != nil && resolved.Get("required").Bool,
			Schema:   resolved.Get("schema"),
			Doc:      resolved.Get("description").Text(),
		})
	}
	return out, nil
}

func (n *Node) itemsOrNil() []*Node {
	if n == nil || n.Kind != 'a' {
		return nil
	}
	return n.Items
}

// Answer is an operation's success answers: the statuses, and the first answer's media type and
// schema; Lines is the NDJSON line of an answer that is JSON by default and NDJSON when asked.
type Answer struct {
	Status []int
	Media  string
	Schema *Node
	Lines  *Node
}

// Answer reads an operation's success answers.
func (s *Spec) Answer(operation SpecOperation) (Answer, error) {
	var out Answer
	first := true
	responses := operation.Node.Get("responses")
	for _, code := range responses.Keys {
		if !IsSuccess(code) {
			continue
		}
		status, err := strconv.Atoi(code)
		if err != nil {
			return out, fmt.Errorf("%s: status %s", operation.ID, code)
		}
		out.Status = append(out.Status, status)
		if !first {
			continue
		}
		first = false
		answer, err := s.Resolve(responses.Get(code))
		if err != nil {
			return out, err
		}
		content := answer.Get("content")
		if content == nil || len(content.Keys) == 0 {
			continue
		}
		out.Media = content.Keys[0]
		out.Schema = content.Get(out.Media).Get("schema")
		if out.Media != ndjson {
			out.Lines = content.Get(ndjson).Get("schema")
		}
	}
	return out, nil
}

var pathParam = regexp.MustCompile(`\{([a-z_]+)\}`)

// PathParams are the names of a path's parameters, in order.
func PathParams(path string) []string {
	var out []string
	for _, match := range pathParam.FindAllStringSubmatch(path, -1) {
		out = append(out, match[1])
	}
	return out
}

// hasTypeKeyword reports whether a schema constrains its type.
func hasTypeKeyword(schema *Node) bool {
	for _, keyword := range typeKeywords {
		if schema.Has(keyword) {
			return true
		}
	}
	return false
}
