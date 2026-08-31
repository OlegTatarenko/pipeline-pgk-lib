package ports

import "context"

type CheckEvent interface {
	Do(ctx context.Context, eventData []byte) (skip bool, err error)
}

type EventHandler interface {
	Do(ctx context.Context, eventData []byte) (skip bool, err error)
}
