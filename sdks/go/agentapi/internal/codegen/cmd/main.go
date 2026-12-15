// Command cmd writes the generated Agent API files of package agentapi from the contract. Run it
// with go generate ./agentapi in sdks/go.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/agentapi/internal/codegen"
)

func main() {
	specPath := flag.String("spec", "../../../specs/agent-api/openapi.json", "the contract")
	dir := flag.String("out", ".", "the agentapi package directory")
	flag.Parse()
	spec, err := codegen.ReadSpec(*specPath)
	if err == nil {
		err = codegen.Write(spec, *dir)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentapi codegen:", err)
		os.Exit(1)
	}
}
