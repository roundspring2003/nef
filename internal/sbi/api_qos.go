package sbi

import (
	"context"
	"io"
	"mime"
	"net/http"

	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/models"
	"github.com/free5gc/util/metrics/sbi"
	"github.com/gin-gonic/gin"
)

func (s *Server) getAsSessionWithQoSRoutes() []Route {
	return []Route{
		{Method: http.MethodPost, Pattern: "/:scsAsId/subscriptions", APIFunc: s.apiCreateQoSSubscription},
		{Method: http.MethodGet, Pattern: "/:scsAsId/subscriptions", APIFunc: s.apiListQoSSubscriptions},
		{Method: http.MethodGet, Pattern: "/:scsAsId/subscriptions/:subscriptionId", APIFunc: s.apiGetQoSSubscription},
		{Method: http.MethodDelete, Pattern: "/:scsAsId/subscriptions/:subscriptionId", APIFunc: s.apiDeleteQoSSubscription},
		{Method: http.MethodPut, Pattern: "/:scsAsId/subscriptions/:subscriptionId", APIFunc: s.apiUpdateQoSSubscription},
		{Method: http.MethodPatch, Pattern: "/:scsAsId/subscriptions/:subscriptionId", APIFunc: s.apiPatchQoSSubscription},
	}
}

func (s *Server) apiCreateQoSSubscription(c *gin.Context) {
	var request models.Nef_AsSessQoS_AsSessionWithQoSSubscription
	if err := c.ShouldBindJSON(&request); err != nil {
		writeQoSProblem(c, openapi.ProblemDetailsMalformedReqSyntax(err.Error()))
		return
	}

	id, subscription, problem := s.Processor().CreateQoSSubscription(c.Param("scsAsId"), request)
	if problem != nil {
		writeQoSProblem(c, problem)
		return
	}
	c.Header("Location", subscription.Self)
	c.JSON(http.StatusCreated, subscription)
	c.Writer.Flush()
	s.Processor().FinishQoSSubscription(context.WithoutCancel(c.Request.Context()), id)
}

func (s *Server) apiListQoSSubscriptions(c *gin.Context) {
	c.JSON(http.StatusOK, s.Processor().ListQoSSubscriptions(c.Param("scsAsId")))
}

func (s *Server) apiGetQoSSubscription(c *gin.Context) {
	subscription, problem := s.Processor().GetQoSSubscription(c.Param("scsAsId"), c.Param("subscriptionId"))
	if problem != nil {
		writeQoSProblem(c, problem)
		return
	}
	c.JSON(http.StatusOK, subscription)
}

func (s *Server) apiDeleteQoSSubscription(c *gin.Context) {
	problem := s.Processor().DeleteQoSSubscription(c.Param("scsAsId"), c.Param("subscriptionId"))
	if problem != nil {
		writeQoSProblem(c, problem)
		return
	}
	c.Status(http.StatusNoContent)
}

func writeQoSProblem(c *gin.Context, problem *models.ProblemDetails) {
	c.Set(sbi.IN_PB_DETAILS_CTX_STR, problem.Cause)
	c.Header("Content-Type", "application/problem+json")
	c.JSON(int(problem.Status), problem)
}

func (s *Server) apiUpdateQoSSubscription(c *gin.Context) {
	var request models.Nef_AsSessQoS_AsSessionWithQoSSubscription
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	if err := c.ShouldBindJSON(&request); err != nil {
		writeQoSProblem(c, openapi.ProblemDetailsMalformedReqSyntax(err.Error()))
		return
	}
	subscription, problem := s.Processor().UpdateQoSSubscription(c.Param("scsAsId"), c.Param("subscriptionId"), request)
	if problem != nil {
		writeQoSProblem(c, problem)
		return
	}
	c.JSON(http.StatusOK, subscription)
	c.Writer.Flush()
	s.Processor().FinishQoSSubscription(context.WithoutCancel(c.Request.Context()), c.Param("subscriptionId"))
}

func (s *Server) apiPatchQoSSubscription(c *gin.Context) {
	mediaType, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil || mediaType != "application/merge-patch+json" {
		c.Status(http.StatusUnsupportedMediaType)
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		writeQoSProblem(c, openapi.ProblemDetailsMalformedReqSyntax("Invalid QoS patch"))
		return
	}
	subscription, problem := s.Processor().PatchQoSSubscription(c.Param("scsAsId"), c.Param("subscriptionId"), body)
	if problem != nil {
		writeQoSProblem(c, problem)
		return
	}
	c.JSON(http.StatusOK, subscription)
	c.Writer.Flush()
	s.Processor().FinishQoSSubscription(context.WithoutCancel(c.Request.Context()), c.Param("subscriptionId"))
}
