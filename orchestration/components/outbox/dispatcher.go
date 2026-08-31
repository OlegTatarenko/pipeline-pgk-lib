package outbox

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/postgres"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/producer"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

const (
	outBoxSelect = `
        SELECT 
            id,
            topic,
            payload
        FROM outbox
        WHERE 
            status='pending' 
          AND 
            (locked_until<now() OR locked_until IS NULL)
          AND 
            locked = FALSE
        ORDER BY id
        FOR UPDATE SKIP LOCKED
        LIMIT 50
    `
	outBoxUpdate = `
			UPDATE outbox
			SET 
			    status='sent',
			    sent_at = now()
			WHERE id = $1
		`

	outBoxInsert = `
			INSERT INTO outbox (
			                    topic, 
			                    payload, 
			                    status, 
			                    locked, 
			                    locked_until
			                    ) 
			VALUES (
			        $1, 
			        $2, 
			        'pending',
			        $3,
			        $4)`
)

type Dispatcher struct {
	db        *pgxpool.Pool
	uow       ports.UnitOfWork
	producers map[string]ports.Producer
	mu        sync.RWMutex
}

// AddProducer ...
func (d *Dispatcher) AddProducer(ctx context.Context, topicName string, prd ports.Producer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.producers == nil {
		d.producers = make(map[string]ports.Producer)
	}
	if _, exist := d.producers[topicName]; exist {
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[%s] producer for the topic %s re-written:old producer setting:%vnew producer setting:%v\n",
				orchestration.OutboxProcessName,
				topicName,
				d.producers[topicName].GetSettings(ctx),
				prd.GetSettings(ctx)))
	}
	d.producers[topicName] = prd
}

// Start ...
func (d *Dispatcher) Start(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.Process(ctx)
		}
	}
}

// Process ...
func (d *Dispatcher) Process(ctx context.Context) {
	rows, err := d.db.Query(ctx, outBoxSelect)
	if err != nil {
		utillogging.ErrorMessage(ctx,
			fmt.Sprintf("[%s]: query error: %v",
				orchestration.OutboxProcessName, err))
		return
	}
	defer func() {
		rows.Close()
	}()
	for rows.Next() {
		var (
			id           int
			topic        string
			payloadBytes []byte
		)
		if err = rows.Scan(&id, &topic, &payloadBytes); err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s]: scan error: %v",
					orchestration.OutboxProcessName, err))
			continue
		}
		prd, ok := func() (ports.Producer, bool) {
			d.mu.RLock()
			defer d.mu.RUnlock()
			p, exists := d.producers[topic]
			return p, exists
		}()
		if !ok {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s]: valid producer not found for the topic: %s",
					orchestration.OutboxProcessName, topic))
			continue
		}
		err = prd.PushMessage(ctx, payloadBytes)
		if err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s]: send error: %v",
					orchestration.OutboxProcessName, err))
			continue
		}
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[%s] send payload to topic:%s",
				orchestration.OutboxProcessName,
				topic))

		_, err = d.db.Exec(ctx, outBoxUpdate, id)
		if err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s]: update error: %v",
					orchestration.OutboxProcessName, err))
		}
	}
}

// PushMessage ...
func (d *Dispatcher) PushMessage(ctx context.Context, msgData ...[]byte) (err error) {
	var (
		uow              ports.UnitOfWork
		ok               bool
		producerSettings producer.ProducerSettings
		lockedUntil      sql.NullTime
	)
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[%s]push message to outbox",
			orchestration.OutboxProcessName))
	uow, ok = utilsuow.UOWFromContext(ctx)
	if !ok {
		d.uow, err = d.db.Begin(ctx)

		defer func() {
			var txErr error
			if err != nil {
				txErr = d.uow.Rollback(ctx)
			} else {
				txErr = d.uow.Commit(ctx)
			}
			if txErr != nil {
				utillogging.ErrorMessage(ctx,
					fmt.Sprintf("[%s]transaction rollback failed:%v",
						orchestration.OutboxProcessName,
						txErr))
			}
		}()
	} else {
		d.uow = uow
	}
	producerSettings, ok = producer.ProducerSettingsFromContext(ctx)
	if !ok {
		err = fmt.Errorf("[%s] producer settings not found in context",
			orchestration.OutboxProcessName)
		return
	}

	if producerSettings.LockTime != nil {
		lockedUntil = sql.NullTime{
			Valid: true,
			Time:  time.Now().Add(*producerSettings.LockTime),
		}
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[%s] push message to outbox with following settings:%v",
			orchestration.OutboxProcessName,
			producerSettings))
	for _, msg := range msgData {
		_, err = d.uow.Exec(ctx, outBoxInsert,
			producerSettings.TopicName,
			msg,
			producerSettings.Locked,
			lockedUntil)
		if err != nil {
			return fmt.Errorf(
				"[%s]insert outbox error: %w",
				orchestration.OutboxProcessName, err)
		}
	}
	return nil
}

func (d *Dispatcher) GetSettings(ctx context.Context) map[string]interface{} {
	dispatcherSettings := make(map[string]any, len(d.producers))
	for topic, prd := range d.producers {
		dispatcherSettings[topic] = prd.GetSettings(ctx)
	}
	return dispatcherSettings
}

// NewDispatcher ...
func NewDispatcher(ctx context.Context) (dispatcher *Dispatcher, err error) {
	d := new(Dispatcher)
	d.db, err = postgres.PGFromContext(ctx)
	d.producers = make(map[string]ports.Producer)
	if err != nil {
		err = fmt.Errorf("[%s] new dispatcher error: %w",
			orchestration.OutboxProcessName, err)
		return
	}
	return d, nil
}
