package outbox

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/postgres"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/producer"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

type uowRecorder struct {
	ports.UnitOfWork
	mu       sync.Mutex
	messages [][]byte
	err      error
}

func (u *uowRecorder) Exec(_ context.Context, _ string, arguments ...any) (pgconn.CommandTag, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.messages = append(u.messages, arguments[1].([]byte))
	return pgconn.NewCommandTag("INSERT 0 1"), u.err
}

type producerNoop struct{}

func (producerNoop) PushMessage(context.Context, ...[]byte) error { return nil }
func (producerNoop) GetSettings(context.Context) map[string]any   { return nil }

func TestDispatcherPushMessageAndProducerRegistration(t *testing.T) {
	tx := &uowRecorder{}
	ctx := utilsuow.WithUOW(context.Background(), tx)
	ctx = producer.WithProducerSettings(ctx, producer.ProducerSettings{TopicName: "out"})
	d := &Dispatcher{}
	if err := d.PushMessage(ctx, []byte("one"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	if len(tx.messages) != 2 {
		t.Fatalf("messages=%q", tx.messages)
	}
	d.AddProducer(ctx, "out", producerNoop{})
	d.AddProducer(ctx, "out", producerNoop{})
	if len(d.producers) != 1 {
		t.Fatalf("producers=%#v", d.producers)
	}
	settings := d.GetSettings(ctx)
	if len(settings) != 1 {
		t.Fatalf("settings=%#v", settings)
	}
}

func TestDispatcherPushMessageFailures(t *testing.T) {
	d := &Dispatcher{}
	tx := &uowRecorder{}
	ctx := utilsuow.WithUOW(context.Background(), tx)
	if err := d.PushMessage(ctx, []byte("one")); err == nil {
		t.Fatal("missing settings accepted")
	}
	tx.err = errors.New("database down")
	ctx = producer.WithProducerSettings(ctx, producer.ProducerSettings{TopicName: "out"})
	if err := d.PushMessage(ctx, []byte("one")); err == nil {
		t.Fatal("database error ignored")
	}
}

func TestNewDispatcherContextValidation(t *testing.T) {
	if _, err := NewDispatcher(context.Background()); err == nil {
		t.Fatal("missing pool accepted")
	}
	ctx := postgres.WithPGInContext(context.Background(), (*pgxpool.Pool)(nil))
	d, err := NewDispatcher(ctx)
	if err != nil || d.producers == nil {
		t.Fatalf("dispatcher=%#v err=%v", d, err)
	}
}
