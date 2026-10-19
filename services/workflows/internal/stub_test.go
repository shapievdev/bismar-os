package internal

import (
	"context"

	"go.temporal.io/sdk/activity"
)

// stubActivities exists only so the test environment has something to register
// under each activity name; every call is replaced by an OnActivity mock.
type stubActivities struct{}

func (stubActivities) ReserveStock(context.Context, ReserveStockInput) (ReserveStockResult, error) {
	return ReserveStockResult{}, nil
}

func (stubActivities) ReleaseStock(context.Context, ReleaseStockInput) error { return nil }

func (stubActivities) ConfirmOrder(context.Context, ConfirmOrderInput) error { return nil }

func (stubActivities) CancelOrder(context.Context, CancelOrderInput) error { return nil }

func (stubActivities) SetOrderStatus(context.Context, SetOrderStatusInput) error { return nil }

func registerAs(name string) activity.RegisterOptions {
	return activity.RegisterOptions{Name: name}
}
