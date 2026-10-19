package main

import (
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"pro.bismar/aios/services/workflows/internal"
)

// workflowOptions pins the workflow's registered name.
//
// Registering by explicit name rather than by function name matters: renaming
// the Go function later would otherwise orphan every in-flight workflow,
// because Temporal looks it up by the name recorded in history.
func workflowOptions() workflow.RegisterOptions {
	return workflow.RegisterOptions{
		Name: internal.WorkflowTypeOrderFulfillment,
	}
}

// activityOptions pins an activity's registered name, for the same reason.
func activityOptions(name string) activity.RegisterOptions {
	return activity.RegisterOptions{Name: name}
}
