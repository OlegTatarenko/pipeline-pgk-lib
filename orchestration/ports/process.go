package ports

import "context"

type Process interface {
	Run(ctx context.Context, input any) (output any, err error)
}
