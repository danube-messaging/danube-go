package integration_tests

import (
	"bytes"
	"context"
	"errors"
	"testing"

	danube "github.com/danube-messaging/danube-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const jsonV1 = `{"type": "object", "properties": {"id": {"type": "integer"}}}`

func registerJSON(t *testing.T, client *danube.DanubeClient, subject string) {
	t.Helper()
	if _, err := client.Schema().RegisterSchema(subject).
		WithType(danube.SchemaTypeJSONSchema).
		WithSchemaData([]byte(jsonV1)).
		Execute(context.Background()); err != nil {
		t.Fatalf("register %s: %v", subject, err)
	}
}

// A soft delete hides a version from "latest" but keeps it readable by subject.
func TestSoftDeletedVersionStillReadableBySubject(t *testing.T) {
	client := setupClient(t)
	ctx := context.Background()
	subject := uniqueTopic("soft-delete-go")
	registerJSON(t, client, subject)

	if _, err := client.Schema().DeleteSubject(ctx, subject, false, false); err != nil {
		t.Fatalf("soft delete: %v", err)
	}
	info, err := client.Schema().GetSubjectVersion(ctx, subject, 1)
	if err != nil {
		t.Fatalf("get soft-deleted version: %v", err)
	}
	if info.Version != 1 || !bytes.Equal(info.SchemaDefinition, []byte(jsonV1)) {
		t.Fatalf("got version %d, definition %q; want the schema exactly as registered", info.Version, info.SchemaDefinition)
	}
	subjects, err := client.Schema().ListSubjects(ctx)
	if err != nil {
		t.Fatalf("list subjects: %v", err)
	}
	for _, s := range subjects {
		if s.GetSubject() == subject {
			t.Fatalf("soft-deleted subject %s is still listed", subject)
		}
	}
}

// A permanent delete of a subject bound to a topic needs force.
func TestPermanentDeleteRefusedWhileTopicUsesSubject(t *testing.T) {
	client := setupClient(t)
	ctx := context.Background()
	subject := uniqueTopic("in-use-go")
	topic := uniqueTopic("/default/in_use_go")
	registerJSON(t, client, subject)

	producer, err := client.NewProducer().WithTopic(topic).WithName("in_use_producer").Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.Create(ctx); err != nil {
		t.Fatalf("create producer: %v", err)
	}
	producer.Close()
	if _, err := client.Schema().ConfigureTopicSchema(ctx, topic, subject, "none", false); err != nil {
		t.Fatalf("bind topic: %v", err)
	}

	_, err = client.Schema().DeleteSubject(ctx, subject, true, false)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("permanent delete of an in-use subject: got %v, want FailedPrecondition", err)
	}
	if _, err := client.Schema().DeleteSubject(ctx, subject, true, true); err != nil {
		t.Fatalf("forced permanent delete: %v", err)
	}
}

func TestSchemaVersionZeroIsRejectedBeforeAnyRPC(t *testing.T) {
	client := setupClient(t)
	producer, err := client.NewProducer().
		WithTopic(uniqueTopic("/default/zero_version_go")).
		WithName("zero_version_producer").
		WithSchemaVersion("any-subject", 0).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.Create(context.Background()); !errors.Is(err, danube.ErrSchema) {
		t.Fatalf("got %v, want ErrSchema", err)
	}
}

func TestPrimitiveTypesRegisterWithoutData(t *testing.T) {
	client := setupClient(t)
	ctx := context.Background()
	subject := uniqueTopic("number-go")
	if _, err := client.Schema().RegisterSchema(subject).WithType(danube.SchemaTypeNumber).Execute(ctx); err != nil {
		t.Fatalf("register number: %v", err)
	}
	info, err := client.Schema().GetLatestSchema(ctx, subject)
	if err != nil {
		t.Fatal(err)
	}
	if info.SchemaType != "number" || len(info.SchemaDefinition) != 0 {
		t.Fatalf("got type %q, definition %q", info.SchemaType, info.SchemaDefinition)
	}
}
