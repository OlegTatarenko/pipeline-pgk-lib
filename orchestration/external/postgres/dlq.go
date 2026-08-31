package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/metrics"
)

const sqlInsertDLQMessage = `
INSERT INTO dlq_message (input_topic_name,failed_handler_name, message_bytes, error_detail)
VALUES ($1, $2, $3,$4)
`

type repository struct {
	pg *pgxpool.Pool
}

// Push сохраняет сообщение в DLQ.
func (r *repository) Push(ctx context.Context, inputTopicName, handlerName string, message []byte, errDetail string) error {
	_, err := r.pg.Exec(ctx, sqlInsertDLQMessage, inputTopicName, handlerName, string(message), errDetail)
	if err != nil {
		return fmt.Errorf("insert dlq_message: %w", err)
	}
	metrics.IncDLQMessage(inputTopicName, handlerName)
	return nil
}

// NewPGDLQRepository ...
func NewPGDLQRepository(pg *pgxpool.Pool) ports.DLQ {
	return &repository{pg: pg}
}
