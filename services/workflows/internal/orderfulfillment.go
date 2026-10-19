// Package internal holds the Temporal workflows and activities.
package internal

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Workflow and signal names. These strings are a contract with orders-svc,
// which starts the workflow and sends the signal; they must not change without
// a migration plan for in-flight workflows.
const (
	WorkflowTypeOrderFulfillment = "OrderFulfillment"
	SignalApproveOrder           = "approve-order"
	QueryOrderState              = "order-state"
)

// ApprovalTimeout bounds how long an order may wait for a human.
//
// Three days rather than "forever": an order that nobody approves is a
// business problem that should surface, and a workflow that waits unboundedly
// pins Temporal history and stock reservations indefinitely.
const ApprovalTimeout = 72 * time.Hour

// OrderFulfillmentInput mirrors the struct in orders-svc. The two services are
// separate deployables, so the shape is duplicated on purpose and the JSON
// field names are the contract.
type OrderFulfillmentInput struct {
	OrderID            string            `json:"order_id"`
	CustomerID         string            `json:"customer_id"`
	WarehouseID        string            `json:"warehouse_id"`
	TotalMinor         int64             `json:"total_minor"`
	Lines              map[string]int64  `json:"lines"`
	ApprovalThreshold  int64             `json:"approval_threshold"`
	RequestedBy        string            `json:"requested_by"`
	PropagatedUserMeta map[string]string `json:"propagated_user_meta"`
}

// ApprovalSignal is the human decision.
type ApprovalSignal struct {
	Approved   bool   `json:"approved"`
	ApprovedBy string `json:"approved_by"`
	Comment    string `json:"comment"`
}

// OrderFulfillmentResult is what the workflow returns.
type OrderFulfillmentResult struct {
	OrderID       string `json:"order_id"`
	ReservationID string `json:"reservation_id"`
	Status        string `json:"status"`
	ApprovedBy    string `json:"approved_by"`
	Reason        string `json:"reason"`
}

// OrderState is exposed through a query so the web UI can show where an order
// stands without polling the database.
type OrderState struct {
	Phase         string `json:"phase"`
	ReservationID string `json:"reservation_id"`
	AwaitingSince string `json:"awaiting_since"`
}

// Phases reported by the query handler.
const (
	PhaseReserving         = "RESERVING"
	PhaseAwaitingApproval  = "AWAITING_APPROVAL"
	PhaseConfirming        = "CONFIRMING"
	PhaseDone              = "DONE"
	PhaseCancelled         = "CANCELLED"
	PhaseInsufficientStock = "INSUFFICIENT_STOCK"
)

// OrderFulfillment reserves stock, waits for approval when the order is large,
// and confirms the order.
//
// Compensation is explicit: every path that abandons the order releases the
// reservation. That is the whole reason this is a workflow and not a
// request handler — the release has to happen even if the process that
// reserved the stock died hours earlier.
func OrderFulfillment(ctx workflow.Context, in OrderFulfillmentInput) (OrderFulfillmentResult, error) {
	logger := workflow.GetLogger(ctx)
	result := OrderFulfillmentResult{OrderID: in.OrderID}

	state := OrderState{Phase: PhaseReserving}
	if err := workflow.SetQueryHandler(ctx, QueryOrderState,
		func() (OrderState, error) { return state, nil }); err != nil {
		return result, fmt.Errorf("set query handler: %w", err)
	}

	// Short activities with aggressive retries: these are RPC calls to our own
	// services, so a failure is almost always transient (restart, rebalance).
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: 10 * time.Minute,
		HeartbeatTimeout:       0,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    8,
			// A rejected business outcome must not be retried: the stock is
			// not going to appear because we asked again.
			NonRetryableErrorTypes: []string{ErrTypeInsufficientStock, ErrTypeInvalidOrder},
		},
	})

	// --- 1. Reserve stock -------------------------------------------------
	var reserve ReserveStockResult
	err := workflow.ExecuteActivity(activityCtx, ActivityReserveStock, ReserveStockInput{
		OrderID:     in.OrderID,
		WarehouseID: in.WarehouseID,
		Lines:       in.Lines,
		// The workflow id is a stable idempotency key: a retried activity, or
		// a workflow replay, reuses the same reservation instead of creating
		// a second one.
		IdempotencyKey: workflow.GetInfo(ctx).WorkflowExecution.ID,
		UserMeta:       in.PropagatedUserMeta,
	}).Get(activityCtx, &reserve)

	switch {
	case err != nil && isInsufficientStock(err):
		state.Phase = PhaseInsufficientStock
		result.Status = PhaseInsufficientStock
		result.Reason = err.Error()
		logger.Warn("order cancelled: not enough stock",
			"order_id", in.OrderID, "error", err)
		return result, cancelOrder(activityCtx, in, "недостаточно остатка")
	case err != nil:
		return result, fmt.Errorf("reserve stock for %s: %w", in.OrderID, err)
	case !reserve.Reserved:
		state.Phase = PhaseInsufficientStock
		result.Status = PhaseInsufficientStock
		result.Reason = fmt.Sprintf("недостаточно остатка по SKU: %v", reserve.InsufficientSKUs)
		logger.Warn("order cancelled: not enough stock",
			"order_id", in.OrderID, "skus", reserve.InsufficientSKUs)
		return result, cancelOrder(activityCtx, in, result.Reason)
	}

	result.ReservationID = reserve.ReservationID
	state.ReservationID = reserve.ReservationID

	if err := workflow.ExecuteActivity(activityCtx, ActivitySetOrderStatus, SetOrderStatusInput{
		OrderID:    in.OrderID,
		CustomerID: in.CustomerID,
		Status:     "RESERVED",
		UserMeta:   in.PropagatedUserMeta,
	}).Get(activityCtx, nil); err != nil {
		return result, releaseAndFail(activityCtx, in, reserve.ReservationID,
			fmt.Errorf("mark order reserved: %w", err))
	}

	// --- 2. Human approval for large orders -------------------------------
	approvedBy := in.RequestedBy
	if in.ApprovalThreshold > 0 && in.TotalMinor > in.ApprovalThreshold {
		state.Phase = PhaseAwaitingApproval
		state.AwaitingSince = workflow.Now(ctx).UTC().Format(time.RFC3339)

		if err := workflow.ExecuteActivity(activityCtx, ActivitySetOrderStatus, SetOrderStatusInput{
			OrderID:    in.OrderID,
			CustomerID: in.CustomerID,
			Status:     "AWAITING_APPROVAL",
			UserMeta:   in.PropagatedUserMeta,
		}).Get(activityCtx, nil); err != nil {
			return result, releaseAndFail(activityCtx, in, reserve.ReservationID,
				fmt.Errorf("mark order awaiting approval: %w", err))
		}

		logger.Info("order is above the approval threshold, waiting for a commercial director",
			"order_id", in.OrderID,
			"total_minor", in.TotalMinor,
			"threshold_minor", in.ApprovalThreshold)

		decision, timedOut := waitForApproval(ctx)

		switch {
		case timedOut:
			state.Phase = PhaseCancelled
			result.Status = PhaseCancelled
			result.Reason = "истёк срок ожидания одобрения"
			logger.Warn("approval timed out, releasing the reservation",
				"order_id", in.OrderID, "timeout", ApprovalTimeout)
			if err := release(activityCtx, reserve.ReservationID, in); err != nil {
				return result, err
			}
			return result, cancelOrder(activityCtx, in, result.Reason)

		case !decision.Approved:
			state.Phase = PhaseCancelled
			result.Status = PhaseCancelled
			result.Reason = "отклонено: " + decision.Comment
			logger.Info("order rejected by the director, releasing the reservation",
				"order_id", in.OrderID, "by", decision.ApprovedBy)
			if err := release(activityCtx, reserve.ReservationID, in); err != nil {
				return result, err
			}
			return result, cancelOrder(activityCtx, in, result.Reason)
		}

		approvedBy = decision.ApprovedBy
		logger.Info("order approved", "order_id", in.OrderID, "by", approvedBy)
	}

	// --- 3. Confirm -------------------------------------------------------
	state.Phase = PhaseConfirming
	if err := workflow.ExecuteActivity(activityCtx, ActivityConfirmOrder, ConfirmOrderInput{
		OrderID:    in.OrderID,
		CustomerID: in.CustomerID,
		ApprovedBy: approvedBy,
		UserMeta:   in.PropagatedUserMeta,
	}).Get(activityCtx, nil); err != nil {
		return result, releaseAndFail(activityCtx, in, reserve.ReservationID,
			fmt.Errorf("confirm order: %w", err))
	}

	state.Phase = PhaseDone
	result.Status = "CONFIRMED"
	result.ApprovedBy = approvedBy
	logger.Info("order fulfilled", "order_id", in.OrderID, "approved_by", approvedBy)
	return result, nil
}

// waitForApproval blocks on the signal or the timeout, whichever comes first.
func waitForApproval(ctx workflow.Context) (ApprovalSignal, bool) {
	var decision ApprovalSignal
	timedOut := false

	signalChan := workflow.GetSignalChannel(ctx, SignalApproveOrder)
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	timer := workflow.NewTimer(timerCtx, ApprovalTimeout)

	selector := workflow.NewSelector(ctx)
	selector.AddReceive(signalChan, func(c workflow.ReceiveChannel, _ bool) {
		c.Receive(ctx, &decision)
		// Stop the timer so the workflow does not keep a pending timer in
		// history for three days after the decision arrived.
		cancelTimer()
	})
	selector.AddFuture(timer, func(f workflow.Future) {
		if err := f.Get(ctx, nil); err == nil {
			timedOut = true
		}
	})
	selector.Select(ctx)

	return decision, timedOut
}

// releaseAndFail compensates the reservation and returns the original error.
// The compensation error, if any, is joined rather than replacing the cause:
// the first failure is what explains the outcome.
func releaseAndFail(
	ctx workflow.Context,
	in OrderFulfillmentInput,
	reservationID string,
	cause error,
) error {
	if err := release(ctx, reservationID, in); err != nil {
		return errors.Join(cause, err)
	}
	if err := cancelOrder(ctx, in, cause.Error()); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func release(ctx workflow.Context, reservationID string, in OrderFulfillmentInput) error {
	// Compensation runs with a disconnected context so it still executes when
	// the workflow itself is being cancelled.
	compCtx, _ := workflow.NewDisconnectedContext(ctx)
	compCtx = workflow.WithActivityOptions(compCtx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: 15 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    time.Minute,
			// More attempts than the forward path: leaking a reservation is
			// worse than retrying for a while.
			MaximumAttempts: 20,
		},
	})

	return workflow.ExecuteActivity(compCtx, ActivityReleaseStock, ReleaseStockInput{
		ReservationID: reservationID,
		UserMeta:      in.PropagatedUserMeta,
	}).Get(compCtx, nil)
}

func cancelOrder(ctx workflow.Context, in OrderFulfillmentInput, reason string) error {
	compCtx, _ := workflow.NewDisconnectedContext(ctx)
	compCtx = workflow.WithActivityOptions(compCtx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: 15 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    20,
		},
	})

	return workflow.ExecuteActivity(compCtx, ActivityCancelOrder, CancelOrderInput{
		OrderID:    in.OrderID,
		CustomerID: in.CustomerID,
		Reason:     reason,
		UserMeta:   in.PropagatedUserMeta,
	}).Get(compCtx, nil)
}

func isInsufficientStock(err error) bool {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Type() == ErrTypeInsufficientStock
	}
	return false
}
