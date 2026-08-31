package ports

import "context"

type Producer interface {
	PushMessage(ctx context.Context, msgData ...[]byte) (err error)

	GetSettings(ctx context.Context) (settings map[string]any)
}
