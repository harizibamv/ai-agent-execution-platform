// Package static embeds the API reference, so the binary does not depend on its working directory.
package static

import _ "embed"

//go:embed openapi.html
var OpenAPIPage []byte

//go:embed openapi.json
var OpenAPISpec []byte
