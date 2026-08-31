package ports

import "context"

type Listener interface {
	Start(ctx context.Context) (err error)
	AddHandler(handler EventHandler)
	Stop() (err error)
}
