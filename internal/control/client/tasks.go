package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

type TaskListFilter struct {
	Module string
	Kind   string
	Status string
	Limit  int
	Offset int
}

func (c *Client) ListTasks(ctx context.Context, filter TaskListFilter) ([]api.TaskInfo, error) {
	q := url.Values{}
	if filter.Module != "" {
		q.Set("module", filter.Module)
	}
	if filter.Kind != "" {
		q.Set("kind", filter.Kind)
	}
	if filter.Status != "" {
		q.Set("status", filter.Status)
	}
	if filter.Limit > 0 {
		q.Set("limit", strconv.Itoa(filter.Limit))
	}
	if filter.Offset > 0 {
		q.Set("offset", strconv.Itoa(filter.Offset))
	}
	var out []api.TaskInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/tasks", q, nil, &out)
	return out, err
}

func (c *Client) GetTask(ctx context.Context, id string) (api.TaskInfo, error) {
	if err := requireID("task id", id); err != nil {
		return api.TaskInfo{}, err
	}
	var out api.TaskInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) ListTaskLogs(ctx context.Context, id string, limit int) ([]api.TaskLogInfo, error) {
	if err := requireID("task id", id); err != nil {
		return nil, err
	}
	q := url.Values{}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []api.TaskLogInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id)+"/logs", q, nil, &out)
	return out, err
}

func (c *Client) RetryTask(ctx context.Context, id string, req api.RetryTaskRequest) (api.TaskInfo, error) {
	if err := requireID("task id", id); err != nil {
		return api.TaskInfo{}, err
	}
	var out api.TaskInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(id)+"/retry", nil, req, &out)
	return out, err
}
