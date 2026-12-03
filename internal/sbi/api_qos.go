package sbi

import (
	"context"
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
