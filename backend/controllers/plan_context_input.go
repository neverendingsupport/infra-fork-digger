package controllers

import (
	"encoding/hex"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/diggerhq/digger/backend/models"
)

type planContextRequest struct {
	repoID                           uint
	pr                               int
	trigger, action, selector        string
	head, base, baseRef, fingerprint string
	extra                            []string
}

func contextError(status int, reason string) *planContextScopeError {
	return &planContextScopeError{Status: status, Reason: reason}
}

func readPlanContextRequest(repo, pr, rawQuery string) (planContextRequest, error) {
	var request planContextRequest
	repoID, err := strconv.ParseUint(repo, 10, 63)
	number, numberErr := strconv.ParseUint(pr, 10, 31)
	if err != nil || numberErr != nil || repoID == 0 || repoID > math.MaxUint || number == 0 {
		return request, contextError(http.StatusBadRequest, "invalid_repository_or_pr")
	}
	if len(rawQuery) > 32*1024 {
		return request, contextError(http.StatusRequestEntityTooLarge, "request_budget_exceeded")
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return request, contextError(http.StatusBadRequest, "invalid_query")
	}
	for name, values := range query {
		switch name {
		case "extra_project":
			if len(values) > 128 {
				return request, contextError(http.StatusRequestEntityTooLarge, "request_budget_exceeded")
			}
		case "version", "trigger", "action", "project", "expected_head_sha", "expected_base_sha", "expected_base_ref", "expected_input_fingerprint":
			if len(values) != 1 || values[0] == "" {
				return request, contextError(http.StatusBadRequest, "invalid_query")
			}
		default:
			return request, contextError(http.StatusUnprocessableEntity, "unsupported_parameter")
		}
	}
	if query.Get("version") != "1" {
		return request, contextError(http.StatusBadRequest, "invalid_version")
	}
	request = planContextRequest{
		repoID: uint(repoID), pr: int(number),
		selector: query.Get("project"),
		head:     query.Get("expected_head_sha"), base: query.Get("expected_base_sha"),
		baseRef: query.Get("expected_base_ref"), fingerprint: query.Get("expected_input_fingerprint"),
		extra: query["extra_project"],
	}
	if !planContextHex(request.head, 40) || !planContextHex(request.base, 40) || request.baseRef == "" || len(request.baseRef) > 1024 || strings.IndexFunc(request.baseRef, unicode.IsControl) >= 0 || (request.fingerprint != "" && !planContextHex(request.fingerprint, 64)) {
		return request, contextError(http.StatusBadRequest, "invalid_generation")
	}
	switch query.Get("trigger") {
	case "comment_plan":
		request.trigger = "comment_plan"
		if query.Has("action") {
			return request, contextError(http.StatusUnprocessableEntity, "unsupported_trigger")
		}
	case "pull_request_plan":
		request.trigger = "pull_request_plan"
		switch query.Get("action") {
		case "opened":
			request.action = "opened"
		case "reopened":
			request.action = "reopened"
		case "synchronize":
			request.action = "synchronize"
		case "ready_for_review":
			request.action = "ready_for_review"
		default:
			return request, contextError(http.StatusUnprocessableEntity, "unsupported_trigger")
		}
		if request.selector != "" {
			return request, contextError(http.StatusUnprocessableEntity, "unsupported_trigger")
		}
	default:
		return request, contextError(http.StatusUnprocessableEntity, "unsupported_trigger")
	}
	if request.selector != "" && !models.ValidPlanContextProjectName(request.selector) {
		return request, contextError(http.StatusBadRequest, "invalid_project")
	}
	for _, name := range request.extra {
		if !models.ValidPlanContextProjectName(name) {
			return request, contextError(http.StatusBadRequest, "invalid_project")
		}
	}
	slices.Sort(request.extra)
	request.extra = slices.Compact(request.extra)
	return request, nil
}

func planContextHex(value string, length int) bool {
	if len(value) != length || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
