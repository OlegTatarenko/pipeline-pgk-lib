package ports

import "context"

type Checker interface {
	CheckLive() bool
	CheckReady(ctx context.Context) bool
}
