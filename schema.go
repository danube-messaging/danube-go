package danube

import (
	"fmt"

	"github.com/danube-messaging/danube-go/proto"
)

// CompatibilityMode defines schema evolution rules.
type CompatibilityMode int

const (
	CompatibilityNone CompatibilityMode = iota
	CompatibilityBackward
	CompatibilityForward
	CompatibilityFull
)

// AsString returns the wire representation of the compatibility mode.
func (c CompatibilityMode) AsString() string {
	switch c {
	case CompatibilityNone:
		return "none"
	case CompatibilityBackward:
		return "backward"
	case CompatibilityForward:
		return "forward"
	case CompatibilityFull:
		return "full"
	default:
		return "backward"
	}
}

// ParseCompatibilityMode parses a lowercase compatibility mode name, as the broker sends it.
func ParseCompatibilityMode(value string) (CompatibilityMode, error) {
	switch value {
	case "none":
		return CompatibilityNone, nil
	case "backward":
		return CompatibilityBackward, nil
	case "forward":
		return CompatibilityForward, nil
	case "full":
		return CompatibilityFull, nil
	default:
		return CompatibilityBackward, fmt.Errorf("unknown compatibility mode '%s'; use none, backward, forward or full", value)
	}
}

// SchemaType defines supported schema formats.
type SchemaType int

const (
	SchemaTypeBytes SchemaType = iota
	SchemaTypeString
	// SchemaTypeNumber is a number as UTF-8 decimal text, e.g. "21.5" or "-3"
	// (no whitespace, NaN or infinity).
	SchemaTypeNumber
	SchemaTypeAvro
	SchemaTypeJSONSchema
)

// HasDefinition reports whether the type carries a schema definition
// (JSON Schema and Avro do; string, number and bytes take none).
func (s SchemaType) HasDefinition() bool {
	return s == SchemaTypeAvro || s == SchemaTypeJSONSchema
}

// AsString returns the wire representation of the schema type.
func (s SchemaType) AsString() string {
	switch s {
	case SchemaTypeBytes:
		return "bytes"
	case SchemaTypeString:
		return "string"
	case SchemaTypeNumber:
		return "number"
	case SchemaTypeAvro:
		return "avro"
	case SchemaTypeJSONSchema:
		return "json_schema"
	default:
		return "bytes"
	}
}

// ParseSchemaType parses a lowercase schema type name, as the broker sends it.
func ParseSchemaType(value string) (SchemaType, error) {
	switch value {
	case "bytes":
		return SchemaTypeBytes, nil
	case "string":
		return SchemaTypeString, nil
	case "number":
		return SchemaTypeNumber, nil
	case "avro":
		return SchemaTypeAvro, nil
	case "json_schema":
		return SchemaTypeJSONSchema, nil
	default:
		return SchemaTypeBytes, fmt.Errorf("unsupported schema type '%s'; use json_schema, avro, string, number, or bytes", value)
	}
}

// SchemaInfo is a user-friendly wrapper around GetSchemaResponse.
// SchemaDefinition holds the schema exactly as registered (JSON Schema or Avro
// JSON); it is empty for string, number and bytes.
type SchemaInfo struct {
	SchemaID         uint64
	Subject          string
	Version          uint32
	SchemaType       string
	SchemaDefinition []byte
	Fingerprint      string
}

// SchemaDefinitionAsString returns the schema definition as a string.
func (s SchemaInfo) SchemaDefinitionAsString() (string, error) {
	return string(s.SchemaDefinition), nil
}

func schemaInfoFromProto(resp *proto.GetSchemaResponse) SchemaInfo {
	return SchemaInfo{
		SchemaID:         resp.GetSchemaId(),
		Subject:          resp.GetSubject(),
		Version:          resp.GetVersion(),
		SchemaType:       resp.GetSchemaType(),
		SchemaDefinition: resp.GetSchemaDefinition(),
		Fingerprint:      resp.GetFingerprint(),
	}
}
