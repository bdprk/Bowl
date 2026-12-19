package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

const (
	ExitOK       = 0
	ExitGeneral  = 1
	ExitUsage    = 2
	ExitNotFound = 3
	ExitConflict = 4
	ExitTimeout  = 124
)

type exitError struct {
	code   int
	err    error
	silent bool
}

func (e *exitError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *exitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func usageError(format string, args ...any) error {
	return &exitError{
		code: ExitUsage,
		err:  fmt.Errorf(format, args...),
	}
}

func handleError(stderr io.Writer, err error, enteredRun bool) int {
	if err == nil {
		return ExitOK
	}

	var ee *exitError
	if errors.As(err, &ee) {
		if !ee.silent && ee.err != nil {
			fmt.Fprintf(stderr, "bowl: %s\n", ee.err.Error())
		}
		return ee.code
	}

	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		fmt.Fprintf(stderr, "bowl: %s\n", apiErr.Error())
		for _, c := range apiErr.Conflicts {
			if c.Reason != "" {
				fmt.Fprintf(stderr, "conflict: %s (%s)\n", c.Path, c.Reason)
			} else {
				fmt.Fprintf(stderr, "conflict: %s\n", c.Path)
			}
		}
		return apiErrorExitCode(apiErr)
	}

	fmt.Fprintf(stderr, "bowl: %s\n", err.Error())
	if !enteredRun {
		return ExitUsage
	}
	return ExitGeneral
}

func apiErrorExitCode(err *client.APIError) int {
	if err == nil {
		return ExitGeneral
	}
	switch err.StatusCode {
	case http.StatusBadRequest:
		return ExitUsage
	case http.StatusNotFound:
		return ExitNotFound
	case http.StatusConflict:
		return ExitConflict
	}
	switch err.Code {
	case api.CodeInvalidInput:
		return ExitUsage
	case api.CodeNotFound:
		return ExitNotFound
	case api.CodeConflict, api.CodeAlreadyExists, api.CodeMountActive, api.CodeCommitNotReady, api.CodeNotRunning:
		return ExitConflict
	}
	return ExitGeneral
}
