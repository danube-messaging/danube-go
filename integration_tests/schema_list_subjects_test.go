package integration_tests

import (
	"context"
	"testing"

	danube "github.com/danube-messaging/danube-go"
)

func TestSchemaRegistryListSubjects(t *testing.T) {
	client := setupClient(t)
	ctx := context.Background()
	schemaClient := client.Schema()

	subject := uniqueTopic("list-subjects-go")
	schemaDef := `{"type": "object", "properties": {"event": {"type": "string"}}, "required": ["event"]}`

	schemaID, err := schemaClient.RegisterSchema(subject).
		WithType(danube.SchemaTypeJSONSchema).
		WithSchemaData([]byte(schemaDef)).
		Execute(ctx)
	if err != nil {
		t.Fatalf("failed to register schema: %v", err)
	}

	subjects, err := schemaClient.ListSubjects(ctx)
	if err != nil {
		t.Fatalf("ListSubjects failed: %v", err)
	}

	var found bool
	for _, s := range subjects {
		if s.GetSubject() == subject {
			found = true
			if s.GetSchemaId() != schemaID {
				t.Fatalf("subject %q schema_id = %d, want %d", subject, s.GetSchemaId(), schemaID)
			}
			if s.GetLatestVersion() != 1 {
				t.Fatalf("subject %q latest_version = %d, want 1", subject, s.GetLatestVersion())
			}
			break
		}
	}
	if !found {
		t.Fatalf("registered subject %q not returned by ListSubjects", subject)
	}
}

