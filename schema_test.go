package danube

import (
	"context"
	"errors"
	"testing"

	"github.com/danube-messaging/danube-go/proto"
)

func TestParseSchemaTypeAcceptsOnlyLowercaseNames(t *testing.T) {
	if got, err := ParseSchemaType("json_schema"); err != nil || got != SchemaTypeJSONSchema {
		t.Fatalf("json_schema: got %v, %v", got, err)
	}
	for _, old := range []string{"protobuf", "JSON_SCHEMA", "jsonschema", "Avro"} {
		if _, err := ParseSchemaType(old); err == nil {
			t.Fatalf("%q must be rejected", old)
		}
	}
}

func TestOnlyJSONSchemaAndAvroHaveADefinition(t *testing.T) {
	for _, st := range []SchemaType{SchemaTypeBytes, SchemaTypeString, SchemaTypeNumber, SchemaTypeAvro, SchemaTypeJSONSchema} {
		want := st == SchemaTypeAvro || st == SchemaTypeJSONSchema
		if st.HasDefinition() != want {
			t.Fatalf("%s: HasDefinition = %v", st.AsString(), st.HasDefinition())
		}
	}
}

func TestParseCompatibilityModeAcceptsOnlyLowercaseNames(t *testing.T) {
	if got, err := ParseCompatibilityMode("backward"); err != nil || got != CompatibilityBackward {
		t.Fatalf("backward: got %v, %v", got, err)
	}
	if _, err := ParseCompatibilityMode("BACKWARD"); err == nil {
		t.Fatal("BACKWARD must be rejected")
	}
}

func TestRegistrationRejectsMissingOrUnexpectedData(t *testing.T) {
	// Fails before any RPC, so no client is needed.
	b := &SchemaRegistrationBuilder{subject: "s"}
	if _, err := b.WithType(SchemaTypeAvro).Execute(context.Background()); !errors.Is(err, ErrSchema) {
		t.Fatalf("avro without data: %v", err)
	}
	b = &SchemaRegistrationBuilder{subject: "s"}
	if _, err := b.WithType(SchemaTypeString).WithSchemaData([]byte("x")).Execute(context.Background()); !errors.Is(err, ErrSchema) {
		t.Fatalf("string with data: %v", err)
	}
}

func TestZeroVersionRef(t *testing.T) {
	cases := map[*proto.SchemaReference]bool{
		{VersionRef: &proto.SchemaReference_PinnedVersion{PinnedVersion: 0}}: true,
		{VersionRef: &proto.SchemaReference_MinVersion{MinVersion: 0}}:       true,
		{VersionRef: &proto.SchemaReference_PinnedVersion{PinnedVersion: 1}}: false,
		{VersionRef: &proto.SchemaReference_UseLatest{UseLatest: true}}:      false,
		{}: false,
	}
	for ref, want := range cases {
		if got := zeroVersionRef(ref); got != want {
			t.Fatalf("%v: got %v, want %v", ref, got, want)
		}
	}
}
