// Package handlers implements the API server interface with request handlers for the CBT API.
package handlers

import (
	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/api/generated"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/gofiber/fiber/v3"
	"github.com/sirupsen/logrus"
)

// IntervalTypeTransformation represents a single transformation step for an interval type
type IntervalTypeTransformation struct {
	Name       string `json:"name"`                 // Display name (e.g., "timestamp", "epoch")
	Expression string `json:"expression,omitempty"` // Optional CEL expression (e.g., "math.floor(value / 12)")
	Format     string `json:"format,omitempty"`     // Optional display format hint (e.g., "datetime", "date", "time")
}

// IntervalTypesConfig maps interval type names to their transformation pipelines
type IntervalTypesConfig map[string][]IntervalTypeTransformation

// Server implements the generated.ServerInterface
type Server struct {
	visibleDAG    func(fiber.Ctx) models.DAGReader
	adminService  admin.Service
	intervalTypes IntervalTypesConfig
	log           logrus.FieldLogger
}

// NewServer creates a new API server instance. visibleDAG returns the models a request may see, and
// is the only way the server reads models.
func NewServer(visibleDAG func(fiber.Ctx) models.DAGReader, adminService admin.Service, intervalTypes IntervalTypesConfig, log logrus.FieldLogger) *Server {
	return &Server{
		visibleDAG:    visibleDAG,
		adminService:  adminService,
		intervalTypes: intervalTypes,
		log:           log.WithField("component", "api.handlers"),
	}
}

// Ensure we implement the interface at compile time
var _ generated.ServerInterface = (*Server)(nil)
