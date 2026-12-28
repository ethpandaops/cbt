// Package tasks provides task handling and execution functionality
package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/observability"
	"github.com/ethpandaops/cbt/pkg/validation"
	"github.com/hibiken/asynq"
	"github.com/sirupsen/logrus"
)

var (
	// ErrModelConfigNotFound is returned when model configuration is not found
	ErrModelConfigNotFound = errors.New("model configuration not found")
	// ErrDependenciesNotSatisfied is returned when dependencies are not satisfied
	ErrDependenciesNotSatisfied = errors.New("dependencies not satisfied")
	// ErrModelIDNotFound is returned when model_id is not found in payload
	ErrModelIDNotFound = errors.New("model_id not found in payload")
	// ErrScanTypeNotFound is returned when scan_type is not found in payload
	ErrScanTypeNotFound = errors.New("scan_type not found in payload")
	// ErrUnexpectedExternalType is returned when an external task type appears in transformation payload.
	ErrUnexpectedExternalType = errors.New("unexpected external task type in transformation payload")
)

// hostnameFn resolves the local hostname.
//
//nolint:gochecknoglobals // injectable seam for testing the hostname error path
var hostnameFn = os.Hostname

// getWorkerID returns the worker ID based on hostname
func getWorkerID() string {
	hostname, err := hostnameFn()
	if err != nil {
		return "worker-unknown"
	}
	return hostname
}

// Handler handles task execution
type Handler struct {
	log             logrus.FieldLogger
	chClient        clickhouse.ClientInterface
	admin           admin.Service
	validator       validation.Validator
	modelExecutor   Executor
	transformations map[string]models.Transformation
}

// ExecutionContext contains all context needed for task execution
type ExecutionContext struct {
	Transformation models.Transformation
	Position       uint64
	Interval       uint64
	ExecutionTime  time.Time // Time the task should execute for (from payload or start time)
	StartTime      time.Time // When the handler started processing
	WorkerID       string
}

// Executor defines the interface for task executors
type Executor interface {
	Execute(ctx context.Context, taskCtx *ExecutionContext) error
	Validate(ctx context.Context, taskCtx *ExecutionContext) error
	UpdateBounds(ctx context.Context, modelID, scanType string) error
}

// NewHandler creates a new task handler
func NewHandler(
	logger logrus.FieldLogger,
	chClient clickhouse.ClientInterface,
	adminService admin.Service,
	validator validation.Validator,
	modelExecutor Executor,
	transformations []models.Transformation,
) *Handler {
	transformationsMap := make(map[string]models.Transformation, len(transformations)) // Add capacity hint
	for _, transformation := range transformations {
		transformationsMap[transformation.GetID()] = transformation
	}

	return &Handler{
		log:             logger,
		chClient:        chClient,
		admin:           adminService,
		validator:       validator,
		modelExecutor:   modelExecutor,
		transformations: transformationsMap,
	}
}

// HandleTransformation handles transformation tasks
func (h *Handler) HandleTransformation(ctx context.Context, t *asynq.Task) error {
	payload, err := h.parseTaskPayload(t.Payload())
	if err != nil {
		return err
	}

	taskContext, err := h.setupTaskContext(payload)
	if err != nil {
		return err
	}

	if err := h.validateAndExecute(ctx, payload, taskContext); err != nil {
		return err
	}

	h.recordTaskSuccess(ctx, payload, taskContext)
	return nil
}

// parseTaskPayload attempts to unmarshal the task payload using the Type discriminator.
// For backwards compatibility with payloads that don't have a Type field, it falls back
// to heuristic-based detection.
func (h *Handler) parseTaskPayload(data []byte) (Payload, error) {
	// First, peek at the Type field to determine the payload type
	var typeCheck struct {
		Type Type `json:"type"`
	}

	if err := json.Unmarshal(data, &typeCheck); err != nil {
		observability.RecordError("task-handler", "unmarshal_error")
		return nil, fmt.Errorf("failed to unmarshal payload: %w", err)
	}

	// Use explicit Type field if present
	switch typeCheck.Type {
	case TypeIncremental:
		var incPayload IncrementalPayload
		if err := json.Unmarshal(data, &incPayload); err != nil {
			observability.RecordError("task-handler", "unmarshal_error")

			return nil, fmt.Errorf("failed to unmarshal incremental payload: %w", err)
		}

		return incPayload, nil

	case TypeScheduled:
		var schPayload ScheduledPayload
		if err := json.Unmarshal(data, &schPayload); err != nil {
			observability.RecordError("task-handler", "unmarshal_error")

			return nil, fmt.Errorf("failed to unmarshal scheduled payload: %w", err)
		}

		return schPayload, nil

	case TypeExternal:
		// External tasks are handled by HandleExternalScan, not this parser
		// This case is here for exhaustiveness; external payloads use a different format
		observability.RecordError("task-handler", "unexpected_external_type")
		return nil, ErrUnexpectedExternalType

	default:
		// Backwards compatibility: Type field not set, use heuristic detection
		// This handles payloads created before the Type field was added
		var incPayload IncrementalPayload
		if err := json.Unmarshal(data, &incPayload); err == nil {
			// Check for incremental-specific fields (Direction is most reliable)
			if incPayload.Direction != "" || incPayload.Position > 0 || incPayload.Interval > 0 {
				return incPayload, nil
			}
		}

		// Default to scheduled payload
		var schPayload ScheduledPayload
		if err := json.Unmarshal(data, &schPayload); err != nil {
			observability.RecordError("task-handler", "unmarshal_error")
			return nil, fmt.Errorf("failed to unmarshal payload: %w", err)
		}
		return schPayload, nil
	}
}

// setupTaskContext prepares the task execution context
func (h *Handler) setupTaskContext(payload Payload) (*ExecutionContext, error) {
	// Log task start
	switch p := payload.(type) {
	case IncrementalPayload:
		h.log.WithFields(logrus.Fields{
			"model_id": p.ModelID,
			"position": p.Position,
			"interval": p.Interval,
		}).Info("Starting incremental transformation task")
	case ScheduledPayload:
		h.log.WithFields(logrus.Fields{
			"model_id":       p.ModelID,
			"execution_time": p.ExecutionTime,
		}).Info("Starting scheduled transformation task")
	}

	startTime := time.Now()
	workerID := getWorkerID()
	observability.RecordTaskStart(payload.GetModelID(), workerID)

	// Get model configuration
	transformationModel, exists := h.transformations[payload.GetModelID()]
	if !exists {
		observability.RecordTaskComplete(payload.GetModelID(), workerID, "failed", time.Since(startTime).Seconds())
		observability.RecordError("task-handler", "model_not_found")
		return nil, ErrModelConfigNotFound
	}

	// Extract parameters based on payload type
	var position, interval uint64
	var executionTime time.Time
	switch p := payload.(type) {
	case IncrementalPayload:
		position = p.Position
		interval = p.Interval
		executionTime = startTime
	case ScheduledPayload:
		executionTime = p.ExecutionTime
	default:
		executionTime = startTime
	}

	return &ExecutionContext{
		Transformation: transformationModel,
		Position:       position,
		Interval:       interval,
		ExecutionTime:  executionTime,
		StartTime:      startTime,
		WorkerID:       workerID,
	}, nil
}

// validateAndExecute handles dependency validation and task execution
func (h *Handler) validateAndExecute(ctx context.Context, payload Payload, taskCtx *ExecutionContext) error {
	// Skip dependency validation for scheduled transformations
	// Scheduled transformations have metadata-only dependencies and run on time-based schedules
	if payload.GetType() != TypeScheduled {
		// Validate dependencies for incremental transformations only
		h.log.WithField("model_id", payload.GetModelID()).Info("Validating dependencies")
		depStartTime := time.Now()
		validationResult, err := h.validateDependencies(ctx, taskCtx)
		depDuration := time.Since(depStartTime).Seconds()

		if err != nil {
			h.log.WithError(err).Error("Dependency validation error")
			observability.RecordDependencyValidation(payload.GetModelID(), "error", depDuration)
			observability.RecordTaskComplete(payload.GetModelID(), taskCtx.WorkerID, "failed", time.Since(taskCtx.StartTime).Seconds())
			observability.RecordError("task-handler", "dependency_validation_error")
			return fmt.Errorf("dependency validation error: %w", err)
		}

		if !validationResult.CanProcess {
			h.log.WithField("model_id", payload.GetModelID()).Warn("Dependencies not satisfied")
			observability.RecordDependencyValidation(payload.GetModelID(), "not_satisfied", depDuration)
			observability.RecordTaskComplete(payload.GetModelID(), taskCtx.WorkerID, "failed", time.Since(taskCtx.StartTime).Seconds())
			return ErrDependenciesNotSatisfied
		}

		observability.RecordDependencyValidation(payload.GetModelID(), "satisfied", depDuration)
		h.log.WithField("model_id", payload.GetModelID()).Info("Dependencies satisfied, executing transformation")
	} else {
		h.log.WithField("model_id", payload.GetModelID()).Info("Scheduled transformation - skipping dependency validation")
	}

	// Execute transformation
	h.log.WithField("model_id", payload.GetModelID()).Info("Calling modelExecutor.Execute")
	if err := h.modelExecutor.Execute(ctx, taskCtx); err != nil {
		h.log.WithError(err).WithField("model_id", payload.GetModelID()).Error("Model execution failed")
		observability.RecordTaskComplete(payload.GetModelID(), taskCtx.WorkerID, "failed", time.Since(taskCtx.StartTime).Seconds())
		observability.RecordError("task-handler", "execution_error")
		return fmt.Errorf("execution error: %w", err)
	}
	h.log.WithField("model_id", payload.GetModelID()).Info("Model execution completed")
	return nil
}

// validateDependencies validates against one read of the admin table, made now rather
// than when the task was queued.
func (h *Handler) validateDependencies(ctx context.Context, taskCtx *ExecutionContext) (validation.Result, error) {
	ctx, err := validation.WithProcessedRanges(ctx, h.admin, taskCtx.Transformation)
	if err != nil {
		return validation.Result{}, err
	}

	return h.validator.ValidateDependencies(ctx, taskCtx.Transformation.GetID(), taskCtx.Position, taskCtx.Interval)
}

// recordTaskSuccess records metrics for successful task completion
func (h *Handler) recordTaskSuccess(ctx context.Context, payload Payload, taskCtx *ExecutionContext) {
	// Record completion in admin table using the transformation handler
	handler := taskCtx.Transformation.GetHandler()
	if handler != nil {
		// Build task info from the payload
		var direction string
		if incPayload, ok := payload.(IncrementalPayload); ok {
			direction = incPayload.Direction
		}

		taskInfo := transformation.TaskInfo{
			Position:  taskCtx.Position,
			Interval:  taskCtx.Interval,
			Timestamp: taskCtx.ExecutionTime,
			Direction: direction,
		}

		if err := handler.RecordCompletion(ctx, h.admin, payload.GetModelID(), taskInfo); err != nil {
			h.log.WithError(err).WithField("model_id", payload.GetModelID()).Error("Failed to record completion in admin table")
			// Don't fail the task, just log the error
		}
	}

	// Record transformation bounds in metrics (only for incremental transformations)
	if !taskCtx.Transformation.GetConfig().IsScheduledType() {
		h.recordModelBounds(ctx, payload.GetModelID())
	}

	// Record successful completion
	observability.RecordTaskComplete(payload.GetModelID(), taskCtx.WorkerID, "success", time.Since(taskCtx.StartTime).Seconds())

	h.log.WithFields(logrus.Fields{
		"model_id": payload.GetModelID(),
		"position": taskCtx.Position,
		"interval": taskCtx.Interval,
		"duration": time.Since(taskCtx.StartTime),
	}).Info("Task completed successfully")
}

// recordModelBounds records a model's processed bounds in metrics
func (h *Handler) recordModelBounds(ctx context.Context, modelID string) {
	ctx, err := admin.WithProcessedRanges(ctx, h.admin, []string{modelID})
	if err != nil {
		h.log.WithError(err).WithField("model_id", modelID).Debug("Failed to read processed ranges for bounds metrics")

		return
	}

	minPos, _ := h.admin.GetFirstPosition(ctx, modelID)
	maxPos, _ := h.admin.GetNextUnprocessedPosition(ctx, modelID)

	if minPos > 0 && maxPos > 0 {
		observability.RecordModelBounds(modelID, minPos, maxPos)
	}
}

// HandleExternalScan handles external model scan tasks (both incremental and full)
func (h *Handler) HandleExternalScan(ctx context.Context, t *asynq.Task) error {
	var payload map[string]string
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		observability.RecordError("external-scan-handler", "unmarshal_error")
		return fmt.Errorf("failed to unmarshal external scan payload: %w", err)
	}

	modelID, ok := payload["model_id"]
	if !ok {
		observability.RecordError("external-scan-handler", "missing_model_id")
		return ErrModelIDNotFound
	}

	scanType, ok := payload["scan_type"]
	if !ok {
		observability.RecordError("external-scan-handler", "missing_scan_type")
		return ErrScanTypeNotFound
	}

	startTime := time.Now()
	workerID := getWorkerID()

	h.log.WithFields(logrus.Fields{
		"model_id":  modelID,
		"scan_type": scanType,
	}).Debug("Processing external scan")

	// Call UpdateBounds with scan type context
	if err := h.modelExecutor.UpdateBounds(ctx, modelID, scanType); err != nil {
		h.log.WithError(err).WithFields(logrus.Fields{
			"model_id":  modelID,
			"scan_type": scanType,
		}).Error("External scan failed")
		observability.RecordTaskComplete(modelID, workerID, "failed", time.Since(startTime).Seconds())
		observability.RecordError("external-scan-handler", "execution_error")

		return fmt.Errorf("execution error: %w", err)
	}

	h.log.WithFields(logrus.Fields{
		"model_id":  modelID,
		"scan_type": scanType,
	}).Debug("External scan completed")

	// Record successful completion
	observability.RecordTaskComplete(modelID, workerID, "success", time.Since(startTime).Seconds())

	h.log.WithFields(logrus.Fields{
		"model_id":  modelID,
		"scan_type": scanType,
		"duration":  time.Since(startTime),
	}).Info("External scan task completed successfully")

	return nil
}

// Routes returns the task handler routes for Asynq
func (h *Handler) Routes() map[string]asynq.HandlerFunc {
	return map[string]asynq.HandlerFunc{
		TypeModelTransformation: h.HandleTransformation,
		"external:incremental":  h.HandleExternalScan,
		"external:full":         h.HandleExternalScan,
	}
}
