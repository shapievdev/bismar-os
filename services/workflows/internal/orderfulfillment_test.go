package internal

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// The approval path is the part of this workflow most likely to break, and the
// hardest to check by hand: it depends on a signal that may never arrive. The
// Temporal test environment runs it with a virtual clock, so a three-day
// timeout is verified in milliseconds.

func baseInput() OrderFulfillmentInput {
	return OrderFulfillmentInput{
		OrderID:           "ORD-test",
		CustomerID:        "CUST-001",
		WarehouseID:       "WH-001",
		TotalMinor:        100_000,
		Lines:             map[string]int64{"SKU-1": 2},
		ApprovalThreshold: 500_000,
		RequestedBy:       "manager1",
	}
}

func TestSmallOrderIsConfirmedWithoutApproval(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{Reserved: true, ReservationID: "RSV-1"}, nil).Once()
	env.OnActivity(ActivitySetOrderStatus, mock.Anything, mock.Anything).
		Return(nil).Once()
	env.OnActivity(ActivityConfirmOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(OrderFulfillment, baseInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	var result OrderFulfillmentResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if result.Status != "CONFIRMED" {
		t.Errorf("status = %q, want CONFIRMED", result.Status)
	}
	if result.ReservationID != "RSV-1" {
		t.Errorf("reservation = %q, want RSV-1", result.ReservationID)
	}
	env.AssertExpectations(t)
}

func TestLargeOrderWaitsForApprovalThenConfirms(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	in := baseInput()
	in.TotalMinor = 900_000 // above the threshold

	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{Reserved: true, ReservationID: "RSV-2"}, nil).Once()
	// Twice: RESERVED, then AWAITING_APPROVAL.
	env.OnActivity(ActivitySetOrderStatus, mock.Anything, mock.Anything).
		Return(nil).Twice()
	env.OnActivity(ActivityConfirmOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalApproveOrder, ApprovalSignal{
			Approved:   true,
			ApprovedBy: "comdir",
		})
	}, 2*time.Hour)

	env.ExecuteWorkflow(OrderFulfillment, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result OrderFulfillmentResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if result.Status != "CONFIRMED" {
		t.Errorf("status = %q, want CONFIRMED", result.Status)
	}
	if result.ApprovedBy != "comdir" {
		t.Errorf("approved_by = %q, want comdir", result.ApprovedBy)
	}
	env.AssertExpectations(t)
}

func TestRejectedOrderReleasesStock(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	in := baseInput()
	in.TotalMinor = 900_000

	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{Reserved: true, ReservationID: "RSV-3"}, nil).Once()
	env.OnActivity(ActivitySetOrderStatus, mock.Anything, mock.Anything).
		Return(nil).Twice()
	// The point of the test: a rejection must release the reservation and
	// cancel the order, not silently leave stock held.
	env.OnActivity(ActivityReleaseStock, mock.Anything, mock.Anything).
		Return(nil).Once()
	env.OnActivity(ActivityCancelOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalApproveOrder, ApprovalSignal{
			Approved:   false,
			ApprovedBy: "comdir",
			Comment:    "лимит клиента исчерпан",
		})
	}, time.Hour)

	env.ExecuteWorkflow(OrderFulfillment, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result OrderFulfillmentResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if result.Status != PhaseCancelled {
		t.Errorf("status = %q, want %s", result.Status, PhaseCancelled)
	}
	env.AssertExpectations(t)
}

func TestApprovalTimeoutReleasesStock(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	in := baseInput()
	in.TotalMinor = 900_000

	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{Reserved: true, ReservationID: "RSV-4"}, nil).Once()
	env.OnActivity(ActivitySetOrderStatus, mock.Anything, mock.Anything).
		Return(nil).Twice()
	env.OnActivity(ActivityReleaseStock, mock.Anything, mock.Anything).
		Return(nil).Once()
	env.OnActivity(ActivityCancelOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	// No signal is ever sent: the virtual clock runs past ApprovalTimeout.
	env.ExecuteWorkflow(OrderFulfillment, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result OrderFulfillmentResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if result.Status != PhaseCancelled {
		t.Errorf("status = %q, want %s", result.Status, PhaseCancelled)
	}
	if result.Reason == "" {
		t.Error("reason is empty; the timeout should be explained in the result")
	}
	env.AssertExpectations(t)
}

func TestInsufficientStockCancelsWithoutRetrying(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	// Reserved=false is a business outcome, not a failure: exactly one call.
	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{
			Reserved:         false,
			InsufficientSKUs: []string{"SKU-1"},
		}, nil).Once()
	env.OnActivity(ActivityCancelOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(OrderFulfillment, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result OrderFulfillmentResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if result.Status != PhaseInsufficientStock {
		t.Errorf("status = %q, want %s", result.Status, PhaseInsufficientStock)
	}
	env.AssertExpectations(t)
}

func TestNonRetryableReserveErrorIsNotRetried(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerStubs(env)

	// Marked non-retryable, so the workflow must see it after one attempt
	// instead of burning through the retry policy.
	env.OnActivity(ActivityReserveStock, mock.Anything, mock.Anything).
		Return(ReserveStockResult{}, temporal.NewNonRetryableApplicationError(
			"insufficient stock", ErrTypeInsufficientStock,
			errors.New("SKU-1: 0 available"))).Once()
	env.OnActivity(ActivityCancelOrder, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(OrderFulfillment, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	env.AssertExpectations(t)
}

// registerStubs registers every activity so the mock expectations can replace
// them. Without registration the test environment rejects the activity by name.
func registerStubs(env *testsuite.TestWorkflowEnvironment) {
	a := &stubActivities{}
	env.RegisterActivityWithOptions(a.ReserveStock, registerAs(ActivityReserveStock))
	env.RegisterActivityWithOptions(a.ReleaseStock, registerAs(ActivityReleaseStock))
	env.RegisterActivityWithOptions(a.ConfirmOrder, registerAs(ActivityConfirmOrder))
	env.RegisterActivityWithOptions(a.CancelOrder, registerAs(ActivityCancelOrder))
	env.RegisterActivityWithOptions(a.SetOrderStatus, registerAs(ActivitySetOrderStatus))
}
