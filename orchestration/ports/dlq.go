package ports

import "context"

type DLQ interface {
	Push(ctx context.Context, inputTopicName, handlerName string, message []byte, errDetail string) error
}
