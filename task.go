package main

import (
	"context"
	"errors"
)

type Getter interface {
	Get(ctx context.Context, address, key string) (string, error)
}

func Get(ctx context.Context, getter Getter, addresses []string, key string) (string, error) {
	if len(addresses) == 0 {
		return "", nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	resCh := make(chan string, len(addresses))
	errCh := make(chan error, len(addresses))

	for _, addr := range addresses {
		go func(a string) {
			val, err := getter.Get(ctx, a, key)
			if err != nil {
				errCh <- err
				return
			}

			select {
			case resCh <- val:
				cancel()
			case <-ctx.Done():

			}
		}(addr)

	}
	for i := 0; i < len(addresses); i++ {
		select {
		case res := <-resCh:
			return res, nil
		case <-errCh:
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return "", context.Canceled
			}
			return "", ctx.Err()

		}
	}

	return "", errors.New("all addresses failed")

}
