package ports

import (
	"context"
)

type Consumer interface {
	FetchMessage(ctx context.Context) (data []byte, commit func() (err error), err error)
	CommitMessage(ctx context.Context, partition int, offset int64) (err error)
	GetTopic() string
}
